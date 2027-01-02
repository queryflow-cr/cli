require "sync"
require "queryflow-engine"
require "object-store"
require "object-store-s3"
require "object-store-gcs"
require "object-store-azure"

module QueryFlow
  class Session
    # Lists all registered catalog names in deterministic sorted order.
    def registered_catalog_names : Array(String)
      @mutex.read { @catalogs.keys.sort! }
    end

    # Lists all registered scalar UDF names in deterministic sorted order.
    def registered_udf_names : Array(String)
      @mutex.read { @udfs.keys.sort! }
    end
  end

  module CLI
    # `ObjectStore` adapter for `http://` and `https://` URIs registered on
    # `ObjectStoreRegistry` (re-attaches the stripped scheme prefix before
    # delegating to `IOStore::HttpObjectStore`).
    class UriSchemeHttpStore
      include IOStore::ObjectStore

      # URI scheme prefix re-attached to relative paths (`"http"` or `"https"`).
      getter scheme : String
      # Underlying `IOStore::HttpObjectStore` performing the HTTP requests.
      getter inner : IOStore::HttpObjectStore

      # Creates an HTTP/HTTPS object-store adapter for `scheme` wrapping `inner`.
      def initialize(@scheme : String, @inner : IOStore::HttpObjectStore = IOStore::HttpObjectStore.new(""))
      end

      # Reads the full byte payload at `path` over HTTP/HTTPS.
      def get(path : String) : Bytes
        @inner.get(full_url(path))
      end

      # Reads `length` bytes starting at `offset` from the HTTP/HTTPS resource at `path`.
      def get_range(path : String, offset : Int64, length : Int64) : Bytes
        @inner.get_range(full_url(path), offset, length)
      end

      # Returns the byte length of the HTTP/HTTPS resource at `path` via `HEAD`.
      def head_size(path : String) : Int64
        @inner.head_size(full_url(path))
      end

      # Returns object metadata (size, ETag, last-modified) for `path` via an HTTP `HEAD` request.
      def head_meta(path : String) : IOStore::ObjectMeta
        @inner.head_meta(full_url(path))
      end

      # Uploads `data` to the HTTP/HTTPS resource at `path`.
      def put(path : String, data : Bytes) : Nil
        @inner.put(full_url(path), data)
      end

      # Lists objects under the HTTP/HTTPS `prefix`.
      def list(prefix : String = "") : Array(String)
        @inner.list(full_url(prefix))
      end

      # Returns `true` if the HTTP/HTTPS resource at `path` exists.
      def exists?(path : String) : Bool
        @inner.exists?(full_url(path))
      end

      # Deletes the HTTP/HTTPS resource at `path`.
      def delete(path : String) : Nil
        @inner.delete(full_url(path))
      end

      # Opens a streaming readable `IO` for the HTTP/HTTPS resource at `path`.
      def open_read_io(path : String) : IO
        @inner.open_read_io(full_url(path))
      end

      # Prepends `@scheme://` to `path` unless it already carries an HTTP(S) scheme.
      private def full_url(path : String) : String
        return path if path.starts_with?("http://") || path.starts_with?("https://")
        "#{@scheme}://#{path}"
      end
    end

    # `ObjectStore` router for `s3://bucket/key` URIs that lazily creates and
    # caches per-bucket `::ObjectStore::S3ObjectStore` instances configured from
    # standard AWS environment variables (`AWS_REGION`, `AWS_DEFAULT_REGION`,
    # `AWS_ENDPOINT_URL`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`,
    # `AWS_SESSION_TOKEN`).
    class S3UriRouterStore
      include IOStore::ObjectStore

      @mutex = Sync::RWLock.new
      @stores = {} of String => ::ObjectStore::S3ObjectStore

      # Reads the full byte payload for the S3 object at `bucket/key`.
      def get(path : String) : Bytes
        store, key = resolve_bucket(path)
        store.get(key)
      end

      # Reads `length` bytes starting at `offset` from the S3 object at `bucket/key`.
      def get_range(path : String, offset : Int64, length : Int64) : Bytes
        store, key = resolve_bucket(path)
        store.get_range(key, offset, length)
      end

      # Returns the byte length of the S3 object at `bucket/key`.
      def head_size(path : String) : Int64
        store, key = resolve_bucket(path)
        store.head_size(key)
      end

      # Returns object metadata for the S3 object identified by `bucket/key`.
      def head_meta(path : String) : IOStore::ObjectMeta
        store, key = resolve_bucket(path)
        store.head_meta(key)
      end

      # Uploads `data` to the S3 object at `bucket/key`.
      def put(path : String, data : Bytes) : Nil
        store, key = resolve_bucket(path)
        store.put(key, data)
      end

      # Lists S3 objects matching `bucket/prefix`, returning `bucket/key` paths.
      def list(prefix : String = "") : Array(String)
        store, key = resolve_bucket(prefix)
        bucket = prefix.split('/', 2)[0]
        store.list(key).map { |k| "#{bucket}/#{k}" }
      end

      # Returns `true` if the S3 object at `bucket/key` exists.
      def exists?(path : String) : Bool
        store, key = resolve_bucket(path)
        store.exists?(key)
      end

      # Deletes the S3 object at `bucket/key`.
      def delete(path : String) : Nil
        store, key = resolve_bucket(path)
        store.delete(key)
      end

      # Opens a streaming readable `IO` for the S3 object at `bucket/key`.
      def open_read_io(path : String) : IO
        store, key = resolve_bucket(path)
        store.open_read_io(key)
      end

      # Splits `path` into `{bucket_store, key}`, lazily caching per-bucket S3 clients.
      private def resolve_bucket(path : String) : {::ObjectStore::S3ObjectStore, String}
        clean = path.lstrip('/')
        parts = clean.split('/', 2)
        bucket = parts[0]
        raise ArgumentError.new("Invalid S3 URI (missing bucket): s3://#{path}") if bucket.empty?
        key = parts[1]? || ""

        store = @mutex.read { @stores[bucket]? }
        unless store
          store = @mutex.write do
            @stores[bucket] ||= begin
              region = ENV["AWS_REGION"]? || ENV["AWS_DEFAULT_REGION"]? || "us-east-1"
              endpoint = ENV["AWS_ENDPOINT_URL"]?
              access_key = ENV["AWS_ACCESS_KEY_ID"]?
              secret_key = ENV["AWS_SECRET_ACCESS_KEY"]?
              session_token = ENV["AWS_SESSION_TOKEN"]?
              ::ObjectStore::S3ObjectStore.new(
                bucket: bucket,
                region: region,
                access_key: access_key,
                secret_key: secret_key,
                session_token: session_token,
                endpoint: endpoint,
                path_style: !endpoint.nil?,
              )
            end
          end
        end
        {store, key}
      end
    end

    # `ObjectStore` router for `gs://bucket/key` URIs lazily creating per-bucket
    # `::ObjectStore::GCSObjectStore` instances.
    class GCSUriRouterStore
      include IOStore::ObjectStore

      @mutex = Sync::RWLock.new
      @stores = {} of String => ::ObjectStore::GCSObjectStore

      # Reads the full byte payload for the GCS object at `bucket/key`.
      def get(path : String) : Bytes
        store, key = resolve_bucket(path)
        store.get(key)
      end

      # Reads `length` bytes starting at `offset` from the GCS object at `bucket/key`.
      def get_range(path : String, offset : Int64, length : Int64) : Bytes
        store, key = resolve_bucket(path)
        store.get_range(key, offset, length)
      end

      # Returns the byte length of the GCS object at `bucket/key`.
      def head_size(path : String) : Int64
        store, key = resolve_bucket(path)
        store.head_size(key)
      end

      # Returns object metadata for the GCS object identified by `bucket/key`.
      def head_meta(path : String) : IOStore::ObjectMeta
        store, key = resolve_bucket(path)
        store.head_meta(key)
      end

      # Uploads `data` to the GCS object at `bucket/key`.
      def put(path : String, data : Bytes) : Nil
        store, key = resolve_bucket(path)
        store.put(key, data)
      end

      # Lists GCS objects matching `bucket/prefix`, returning `bucket/key` paths.
      def list(prefix : String = "") : Array(String)
        store, key = resolve_bucket(prefix)
        bucket = prefix.lstrip('/').split('/', 2)[0]
        store.list(key).map { |k| "#{bucket}/#{k}" }
      end

      # Returns `true` if the GCS object at `bucket/key` exists.
      def exists?(path : String) : Bool
        store, key = resolve_bucket(path)
        store.exists?(key)
      end

      # Deletes the GCS object at `bucket/key`.
      def delete(path : String) : Nil
        store, key = resolve_bucket(path)
        store.delete(key)
      end

      # Opens a streaming readable `IO` for the GCS object at `bucket/key`.
      def open_read_io(path : String) : IO
        store, key = resolve_bucket(path)
        store.open_read_io(key)
      end

      # Splits `path` into `{bucket_store, key}`, lazily caching per-bucket GCS clients.
      private def resolve_bucket(path : String) : {::ObjectStore::GCSObjectStore, String}
        clean = path.lstrip('/')
        parts = clean.split('/', 2)
        bucket = parts[0]
        raise ArgumentError.new("Invalid GCS URI (missing bucket): gs://#{path}") if bucket.empty?
        key = parts[1]? || ""
        store = @mutex.read { @stores[bucket]? }
        unless store
          store = @mutex.write do
            @stores[bucket] ||= ::ObjectStore::GCSObjectStore.new(bucket: bucket)
          end
        end
        {store, key}
      end
    end

    # `ObjectStore` router for `az://container/key` and `abfs[s]://container@account.dfs.core.windows.net/key` URIs.
    class AzureUriRouterStore
      include IOStore::ObjectStore

      @mutex = Sync::RWLock.new
      @stores = {} of String => ::ObjectStore::AzureObjectStore

      # Reads the full byte payload for the Azure Blob object at `container/key`.
      def get(path : String) : Bytes
        store, key = resolve_container(path)
        store.get(key)
      end

      # Reads `length` bytes starting at `offset` from the Azure Blob object at `container/key`.
      def get_range(path : String, offset : Int64, length : Int64) : Bytes
        store, key = resolve_container(path)
        store.get_range(key, offset, length)
      end

      # Returns the byte length of the Azure Blob object at `container/key`.
      def head_size(path : String) : Int64
        store, key = resolve_container(path)
        store.head_size(key)
      end

      # Returns object metadata for the Azure Blob object identified by `container/key`.
      def head_meta(path : String) : IOStore::ObjectMeta
        store, key = resolve_container(path)
        store.head_meta(key)
      end

      # Uploads `data` to the Azure Blob object at `container/key`.
      def put(path : String, data : Bytes) : Nil
        store, key = resolve_container(path)
        store.put(key, data)
      end

      # Lists Azure Blob objects matching `container/prefix`, returning `container/key` paths.
      def list(prefix : String = "") : Array(String)
        store, key = resolve_container(prefix)
        head = prefix.lstrip('/').split('/', 2)[0]
        store.list(key).map { |k| "#{head}/#{k}" }
      end

      # Returns `true` if the Azure Blob object at `container/key` exists.
      def exists?(path : String) : Bool
        store, key = resolve_container(path)
        store.exists?(key)
      end

      # Deletes the Azure Blob object at `container/key`.
      def delete(path : String) : Nil
        store, key = resolve_container(path)
        store.delete(key)
      end

      # Opens a streaming readable `IO` for the Azure Blob object at `container/key`.
      def open_read_io(path : String) : IO
        store, key = resolve_container(path)
        store.open_read_io(key)
      end

      # Splits `path` into `{container_store, key}`, lazily caching per-container Azure clients.
      private def resolve_container(path : String) : {::ObjectStore::AzureObjectStore, String}
        clean = path.lstrip('/')
        parts = clean.split('/', 2)
        authority = parts[0]
        key = parts[1]? || ""
        store = @mutex.read { @stores[authority]? }
        unless store
          store = @mutex.write do
            @stores[authority] ||= begin
              uri = authority.includes?('@') ? "abfs://#{authority}" : "az://#{authority}"
              ::ObjectStore::AzureObjectStore.from_uri(uri)
            end
          end
        end
        {store, key}
      end
    end
  end
end
