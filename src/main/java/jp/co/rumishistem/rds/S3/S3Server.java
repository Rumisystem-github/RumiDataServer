package jp.co.rumishistem.rds.S3;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.MessageDigest;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
import jp.co.rumishistem.libjrumiserver.SnowFlake;
import jp.co.rumishistem.rds.Compress;
import jp.co.rumishistem.rds.Config;
import jp.co.rumishistem.rds.FilerWorker;
import jp.co.rumishistem.rds.Main;
import jp.co.rumishistem.rds.MimeType;
import jp.co.rumishistem.rds.Type.CompressType;
import org.bouncycastle.crypto.digests.Blake3Digest;
import su.rumishistem.rumi_java_logger.SeverityLevel;
import su.rumishistem.rumi_java_sql.SQL;
import su.rumishistem.rumi_java_sql.SQLC;
import su.rumishistem.rumi_java_sql.SQLValue;

/**
 * S3互換サーバー。
 * path-style（http://host:port/bucket/key）を基本とし、
 * Config.iniの[S3] DOMAINを設定した場合はvirtual-host-styleも受ける。
 * バケットはDATA_BUCKET登録テーブルで管理し、DATA_LINK.BUCKET_IDはそこへの外部キー。
 * オブジェクト実体はDATA_FILE/Data配下、リンクはDATA_LINKで管理する。
 */
public class S3Server {
	private final static String XMLNS = "http://s3.amazonaws.com/doc/2006-03-01/";
	private final static DateTimeFormatter ISO_DATE = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").withZone(ZoneOffset.UTC);
	private final static Object put_lock = new Object();
	private final static java.util.concurrent.ConcurrentHashMap<String, MultipartSession> multipart_session_map = new java.util.concurrent.ConcurrentHashMap<>();

	private static class MultipartSession {
		String bucket;
		String key;
		boolean is_public;
		String content_type;
		String cache_control;
		String content_disposition;
		String content_encoding;
	}

	private static class S3Exception extends Exception {
		final String code;
		final int status;

		S3Exception(String code, int status, String message) {
			super(message);
			this.code = code;
			this.status = status;
		}
	}

	private static class LinkInfo {
		long link_id;
		Long file_id;
		boolean processed;
		String name;
		long size;
		String mimetype;
		String cache_control;
		String content_disposition;
		String content_encoding;
		String etag;
		Path path;
		CompressType compress = CompressType.None;
	}

	public static void start() {
		try {
			Files.createDirectories(Config.Dir.Tmp);
			Files.createDirectories(Config.Dir.Data);
			Compress.init_decode_cache();

			HttpServer server = HttpServer.create(new InetSocketAddress(Config.S3.Host, Config.S3.Port), 0);
			server.createContext("/", new HttpHandler() {
				@Override
				public void handle(HttpExchange exchange) throws IOException {
					handle_request(exchange);
				}
			});
			server.setExecutor(Executors.newCachedThreadPool());
			server.start();
			Main.logger.print(SeverityLevel.Ok, "[ S3 ] " + Config.S3.Host + ":" + Config.S3.Port + " で待ち受け開始");
		} catch (Exception ex) {
			ex.printStackTrace();
			Main.logger.print(SeverityLevel.Error, "[ S3 ] 起動に失敗しました");
		}
	}

	private static void handle_request(HttpExchange exchange) {
		String request_id = UUID.randomUUID().toString().replace("-", "").toUpperCase();
		try {
			String method = exchange.getRequestMethod();
			String raw_path = exchange.getRequestURI().getRawPath();
			String raw_query = exchange.getRequestURI().getRawQuery();
			Map<String, List<String>> header_map = exchange.getRequestHeaders();
			Map<String, String> query_map = S3Auth.parse_query(raw_query);

			//認証
			S3Auth.Result auth = S3Auth.parse(method, raw_path, raw_query, header_map);
			authenticate(auth);

			//バケットとキーの取り出し
			String bucket = null;
			String key = null;
			String host = header_first(exchange, "host");
			if (host != null) {
				int colon = host.lastIndexOf(':');
				if (colon > 0) host = host.substring(0, colon);
			}
			if (Config.S3.Domain.equals("") == false && host != null && host.endsWith("." + Config.S3.Domain)) {
				bucket = host.substring(0, host.length() - Config.S3.Domain.length() - 1);
				key = decode_path(raw_path);
				if (key.startsWith("/")) key = key.substring(1);
				if (key.equals("")) key = null;
			} else {
				String path = decode_path(raw_path);
				if (path.startsWith("/")) path = path.substring(1);
				if (path.equals("") == false) {
					int slash = path.indexOf('/');
					if (slash < 0) {
						bucket = path;
					} else {
						bucket = path.substring(0, slash);
						key = path.substring(slash + 1);
						if (key.equals("")) key = null;
					}
				}
			}

			route(exchange, method, bucket, key, query_map, auth, request_id);
		} catch (S3Auth.AuthException ex) {
			send_error_quiet(exchange, ex.status, ex.code, ex.getMessage(), request_id);
		} catch (S3Exception ex) {
			send_error_quiet(exchange, ex.status, ex.code, ex.getMessage(), request_id);
		} catch (IOException ex) {
			if (is_client_disconnect(ex)) {
				//Range切り替え等でクライアントが切るのは正常挙動なので何も出さない
			} else {
				ex.printStackTrace();
				send_error_quiet(exchange, 500, "InternalError", String.valueOf(ex.getMessage()), request_id);
			}
		} catch (Exception ex) {
			ex.printStackTrace();
			send_error_quiet(exchange, 500, "InternalError", String.valueOf(ex.getMessage()), request_id);
		} finally {
			exchange.close();
		}
	}

	private static void authenticate(S3Auth.Result auth) throws Exception {
		SQLC sql = SQL.new_connection();
		try {
			Map<String, SQLValue>[] select = sql.select_execute(
				"SELECT `SECRET_KEY`, `IS_ENABLED` FROM `DATA_S3_USER` WHERE `ACCESS_KEY` = ?;",
				new Object[] { auth.access_key }
			);
			if (select.length == 0) {
				throw new S3Exception("InvalidAccessKeyId", 403, "アクセスキーが存在しません");
			}
			if (bool_value(select[0].get("IS_ENABLED")) == false) {
				throw new S3Exception("AccessDenied", 403, "このユーザーは無効化されています");
			}
			String secret = select[0].get("SECRET_KEY").as_string();
			if (S3Auth.verify_signature(auth, secret) == false) {
				throw new S3Exception("SignatureDoesNotMatch", 403, "署名が一致しません");
			}
		} finally {
			sql.close();
		}
	}

	private static void route(HttpExchange exchange, String method, String bucket, String key, Map<String, String> query_map, S3Auth.Result auth, String request_id) throws Exception {
		//未対応のサブリソース
		String[] unsupported_list = new String[] {
			"versioning", "acl", "policy", "cors", "tagging", "lifecycle",
			"website", "logging", "notification", "replication", "encryption", "object-lock", "restore", "select"
		};
		for (String name : unsupported_list) {
			if (query_map.containsKey(name)) {
				throw new S3Exception("NotImplemented", 501, "この操作は未実装です: " + name);
			}
		}

		if (bucket == null) {
			if (method.equals("GET")) {
				list_buckets(exchange, request_id);
				return;
			}
			throw new S3Exception("MethodNotAllowed", 405, "対応していない操作です");
		}

		if (key == null) {
			if (method.equals("PUT")) {
				create_bucket(exchange, bucket, request_id);
				return;
			}
			if (method.equals("DELETE")) {
				delete_bucket(exchange, bucket, request_id);
				return;
			}
			if (method.equals("HEAD")) {
				head_bucket(exchange, bucket, auth, request_id);
				return;
			}
			if (method.equals("GET") && query_map.containsKey("location")) {
				send_xml(exchange, 200, "<?xml version=\"1.0\" encoding=\"UTF-8\"?>"
					+ "<LocationConstraint xmlns=\"" + XMLNS + "\">" + xml_escape(auth.region) + "</LocationConstraint>", request_id);
				return;
			}
			if (method.equals("GET")) {
				list_objects(exchange, bucket, query_map, request_id);
				return;
			}
			if (method.equals("POST") && query_map.containsKey("delete")) {
				delete_objects(exchange, bucket, request_id);
				return;
			}
			throw new S3Exception("MethodNotAllowed", 405, "対応していない操作です");
		}

		if (method.equals("POST") && query_map.containsKey("uploads")) {
			create_multipart(exchange, bucket, key, request_id);
			return;
		}
		if (method.equals("PUT") && query_map.containsKey("uploadId")) {
			upload_part(exchange, bucket, key, query_map, request_id);
			return;
		}
		if (method.equals("POST") && query_map.containsKey("uploadId")) {
			complete_multipart(exchange, bucket, key, query_map, request_id);
			return;
		}
		if (method.equals("DELETE") && query_map.containsKey("uploadId")) {
			abort_multipart(exchange, query_map, request_id);
			return;
		}
		if (method.equals("GET") && query_map.containsKey("uploadId")) {
			list_parts(exchange, bucket, key, query_map, request_id);
			return;
		}
		if (method.equals("PUT")) {
			if (header_first(exchange, "x-amz-copy-source") != null) {
				throw new S3Exception("NotImplemented", 501, "CopyObjectは未実装です");
			}
			put_object(exchange, bucket, key, auth, request_id);
			return;
		}
		if (method.equals("GET")) {
			get_object(exchange, bucket, key, false, request_id);
			return;
		}
		if (method.equals("HEAD")) {
			get_object(exchange, bucket, key, true, request_id);
			return;
		}
		if (method.equals("DELETE")) {
			delete_object(bucket, key);
			send_empty(exchange, 204, request_id);
			return;
		}
		throw new S3Exception("MethodNotAllowed", 405, "対応していない操作です");
	}

	//バケット操作

	private static void list_buckets(HttpExchange exchange, String request_id) throws Exception {
		TreeMap<String, Boolean> bucket_map = new TreeMap<>();
		SQLC sql = SQL.new_connection();
		try {
			Map<String, SQLValue>[] select = sql.select_execute("SELECT `NAME` FROM `DATA_BUCKET`;", new Object[0]);
			for (Map<String, SQLValue> row : select) {
				bucket_map.put(row.get("NAME").as_string(), true);
			}
		} finally {
			sql.close();
		}

		StringBuilder sb = new StringBuilder();
		sb.append("<?xml version=\"1.0\" encoding=\"UTF-8\"?>");
		sb.append("<ListAllMyBucketsResult xmlns=\"").append(XMLNS).append("\">");
		sb.append("<Owner><ID>rumiserver</ID><DisplayName>rumiserver</DisplayName></Owner>");
		sb.append("<Buckets>");
		for (String name : bucket_map.keySet()) {
			sb.append("<Bucket><Name>").append(xml_escape(name)).append("</Name>");
			sb.append("<CreationDate>").append(ISO_DATE.format(Instant.now())).append("</CreationDate></Bucket>");
		}
		sb.append("</Buckets></ListAllMyBucketsResult>");
		send_xml(exchange, 200, sb.toString(), request_id);
	}

	private static void create_bucket(HttpExchange exchange, String bucket, String request_id) throws Exception {
		validate_bucket_name(bucket);
		//本文（CreateBucketConfiguration）は読み捨てる
		exchange.getRequestBody().readAllBytes();

		SQLC sql = SQL.new_connection();
		try {
			Map<String, SQLValue>[] select = sql.select_execute("SELECT `NAME` FROM `DATA_BUCKET` WHERE `NAME` = ?;", new Object[] { bucket });
			if (select.length == 0) {
				sql.update_execute("INSERT INTO `DATA_BUCKET` (`NAME`) VALUES (?);", new Object[] { bucket });
				sql.commit();
			}
		} finally {
			sql.close();
		}
		exchange.getResponseHeaders().set("Location", "/" + bucket);
		send_empty(exchange, 200, request_id);
	}

	private static void delete_bucket(HttpExchange exchange, String bucket, String request_id) throws Exception {
		SQLC sql = SQL.new_connection();
		try {
			if (bucket_exists(sql, bucket) == false) {
				throw new S3Exception("NoSuchBucket", 404, "バケットが存在しません");
			}
			Map<String, SQLValue>[] select = sql.select_execute(
				"SELECT l.`ID` FROM `DATA_LINK` l JOIN `DATA_BUCKET` b ON b.`ID` = l.`BUCKET_ID` WHERE b.`NAME` = ? LIMIT 1;",
				new Object[] { bucket }
			);
			if (select.length > 0) {
				throw new S3Exception("BucketNotEmpty", 409, "バケットが空ではありません");
			}
			sql.update_execute("DELETE FROM `DATA_BUCKET` WHERE `NAME` = ? LIMIT 1;", new Object[] { bucket });
			sql.commit();
		} finally {
			sql.close();
		}
		send_empty(exchange, 204, request_id);
	}

	private static void head_bucket(HttpExchange exchange, String bucket, S3Auth.Result auth, String request_id) throws Exception {
		SQLC sql = SQL.new_connection();
		try {
			if (bucket_exists(sql, bucket) == false) {
				throw new S3Exception("NoSuchBucket", 404, "バケットが存在しません");
			}
		} finally {
			sql.close();
		}
		exchange.getResponseHeaders().set("x-amz-bucket-region", auth.region);
		send_empty(exchange, 200, request_id);
	}

	private static boolean bucket_exists(SQLC sql, String bucket) throws Exception {
		//DATA_LINK.BUCKET_IDはDATA_BUCKETへの外部キーなので、登録テーブルだけ見ればよい
		Map<String, SQLValue>[] select = sql.select_execute("SELECT `NAME` FROM `DATA_BUCKET` WHERE `NAME` = ?;", new Object[] { bucket });
		return select.length > 0;
	}

	private static void validate_bucket_name(String bucket) throws S3Exception {
		if (bucket.length() < 3 || bucket.length() > 63) {
			throw new S3Exception("InvalidBucketName", 400, "バケット名は3〜63文字です");
		}
		if (bucket.matches("[a-z0-9][a-z0-9.\\-]*[a-z0-9]") == false || bucket.contains("..")) {
			throw new S3Exception("InvalidBucketName", 400, "バケット名が不正です");
		}
	}

	//オブジェクト操作

	private static void list_objects(HttpExchange exchange, String bucket, Map<String, String> query_map, String request_id) throws Exception {
		boolean v2 = "2".equals(query_map.get("list-type"));
		String prefix = query_map.getOrDefault("prefix", "");
		String delimiter = query_map.getOrDefault("delimiter", "");
		int max_keys = 1000;
		if (query_map.containsKey("max-keys")) {
			try {
				max_keys = Integer.parseInt(query_map.get("max-keys"));
			} catch (NumberFormatException ex) {
				throw new S3Exception("InvalidArgument", 400, "max-keysが不正です");
			}
			if (max_keys < 0) max_keys = 0;
			if (max_keys > 1000) max_keys = 1000;
		}
		String start_after = query_map.getOrDefault("start-after", "");
		if (query_map.containsKey("continuation-token")) {
			start_after = new String(Base64.getUrlDecoder().decode(query_map.get("continuation-token")), StandardCharsets.UTF_8);
		}
		if (v2 == false && query_map.containsKey("marker")) {
			start_after = query_map.get("marker");
		}
		boolean url_encoding = "url".equals(query_map.get("encoding-type"));

		List<LinkInfo> info_list = new ArrayList<>();
		SQLC sql = SQL.new_connection();
		try {
			if (bucket_exists(sql, bucket) == false) {
				throw new S3Exception("NoSuchBucket", 404, "バケットが存在しません");
			}
			String like = escape_like(prefix) + "%";
			Map<String, SQLValue>[] select = sql.select_execute(
				"SELECT l.`ID` AS LINK_ID, l.`FILE` AS FILE_ID, l.`IS_PROCESSED` AS PROCESSED, l.`NAME` AS NAME, f.`SIZE` AS SIZE, f.`HASH` AS HASH, f.`COMPRESS` AS COMPRESS "
				+ "FROM `DATA_LINK` l JOIN `DATA_BUCKET` b ON b.`ID` = l.`BUCKET_ID` LEFT JOIN `DATA_FILE` f ON f.`ID` = l.`FILE` "
				+ "WHERE b.`NAME` = ? AND l.`IS_DELETED` = 0 AND l.`NAME` LIKE ? ESCAPE '\\\\' ORDER BY l.`NAME` ASC;",
				new Object[] { bucket, like }
			);
			for (Map<String, SQLValue> row : select) {
				LinkInfo info = row_to_info(row);
				if (info.name.startsWith(prefix) == false) continue;
				if (start_after.equals("") == false && info.name.compareTo(start_after) <= 0) continue;
				info_list.add(info);
			}
		} finally {
			sql.close();
		}

		StringBuilder contents = new StringBuilder();
		StringBuilder common_prefix = new StringBuilder();
		TreeMap<String, Boolean> seen_prefix = new TreeMap<>();
		int count = 0;
		boolean truncated = false;
		String last_name = null;

		for (LinkInfo info : info_list) {
			String rest = info.name.substring(prefix.length());
			if (delimiter.equals("") == false) {
				int index = rest.indexOf(delimiter);
				if (index >= 0) {
					String group = prefix + rest.substring(0, index + delimiter.length());
					if (seen_prefix.containsKey(group)) {
						last_name = info.name;
						continue;
					}
					if (count >= max_keys) {
						truncated = true;
						break;
					}
					seen_prefix.put(group, true);
					common_prefix.append("<CommonPrefixes><Prefix>").append(xml_escape(encode_key(group, url_encoding))).append("</Prefix></CommonPrefixes>");
					count += 1;
					last_name = info.name;
					continue;
				}
			}
			if (count >= max_keys) {
				truncated = true;
				break;
			}
			contents.append("<Contents>");
			contents.append("<Key>").append(xml_escape(encode_key(info.name, url_encoding))).append("</Key>");
			contents.append("<LastModified>").append(ISO_DATE.format(last_modified(info))).append("</LastModified>");
			contents.append("<ETag>\"").append(info.etag).append("\"</ETag>");
			contents.append("<Size>").append(info.size).append("</Size>");
			contents.append("<StorageClass>STANDARD</StorageClass>");
			contents.append("</Contents>");
			count += 1;
			last_name = info.name;
		}

		StringBuilder sb = new StringBuilder();
		sb.append("<?xml version=\"1.0\" encoding=\"UTF-8\"?>");
		sb.append("<ListBucketResult xmlns=\"").append(XMLNS).append("\">");
		sb.append("<Name>").append(xml_escape(bucket)).append("</Name>");
		sb.append("<Prefix>").append(xml_escape(encode_key(prefix, url_encoding))).append("</Prefix>");
		if (delimiter.equals("") == false) {
			sb.append("<Delimiter>").append(xml_escape(encode_key(delimiter, url_encoding))).append("</Delimiter>");
		}
		if (url_encoding) sb.append("<EncodingType>url</EncodingType>");
		if (v2) {
			sb.append("<KeyCount>").append(count).append("</KeyCount>");
			sb.append("<MaxKeys>").append(max_keys).append("</MaxKeys>");
			if (query_map.containsKey("continuation-token")) {
				sb.append("<ContinuationToken>").append(xml_escape(query_map.get("continuation-token"))).append("</ContinuationToken>");
			}
			if (truncated && last_name != null) {
				String token = Base64.getUrlEncoder().withoutPadding().encodeToString(last_name.getBytes(StandardCharsets.UTF_8));
				sb.append("<NextContinuationToken>").append(token).append("</NextContinuationToken>");
			}
		} else {
			sb.append("<Marker>").append(xml_escape(encode_key(start_after, url_encoding))).append("</Marker>");
			sb.append("<MaxKeys>").append(max_keys).append("</MaxKeys>");
			if (truncated && last_name != null) {
				sb.append("<NextMarker>").append(xml_escape(encode_key(last_name, url_encoding))).append("</NextMarker>");
			}
		}
		sb.append("<IsTruncated>").append(truncated).append("</IsTruncated>");
		sb.append(contents);
		sb.append(common_prefix);
		sb.append("</ListBucketResult>");
		send_xml(exchange, 200, sb.toString(), request_id);
	}

	private static void put_object(HttpExchange exchange, String bucket, String key, S3Auth.Result auth, String request_id) throws Exception {
		InputStream in = exchange.getRequestBody();
		String content_encoding = header_first(exchange, "content-encoding");
		if ((content_encoding != null && content_encoding.contains("aws-chunked"))
			|| auth.payload_hash.startsWith("STREAMING-")) {
			in = S3Auth.aws_chunked_stream(in);
		}
		String etag = store_object(bucket, key, in,
			is_public_acl(header_first(exchange, "x-amz-acl")),
			header_first(exchange, "content-type"),
			header_first(exchange, "cache-control"),
			header_first(exchange, "content-disposition"),
			clean_content_encoding(content_encoding),
			auth.payload_hash);
		exchange.getResponseHeaders().set("ETag", "\"" + etag + "\"");
		send_empty(exchange, 200, request_id);
	}

	//x-amz-aclのpublic-read系をリンクの公開フラグとして解釈する（Misskeyはpublic-readを付けてPutする）
	//公開配信自体は別経路（RumiDataServerGet）がIS_PUBLICを見て行う
	private static boolean is_public_acl(String acl) {
		if (acl == null) return false;
		String value = acl.trim().toLowerCase();
		return value.equals("public-read") || value.equals("public-read-write");
	}

	private static String clean_content_encoding(String content_encoding) {
		if (content_encoding == null) return null;
		String cleaned = content_encoding.replace("aws-chunked", "").replaceAll("^[, ]+|[, ]+$", "").trim();
		if (cleaned.equals("")) return null;
		return cleaned;
	}

	private static String store_object(String bucket, String key, InputStream in, boolean is_public, String content_type, String cache_control, String content_disposition, String content_encoding, String payload_hash) throws Exception {
		if (key.length() > 256) {
			throw new S3Exception("KeyTooLongError", 400, "キーは256文字までです（DATA_LINK.NAMEの制約）");
		}
		if (content_type == null) content_type = "application/octet-stream";

		//本文をtmpへ流しながらハッシュを取る
		Path tmp_path = Config.Dir.Tmp.resolve("s3-" + UUID.randomUUID().toString());
		Blake3Digest blake3 = new Blake3Digest(256);
		MessageDigest sha256 = MessageDigest.getInstance("SHA-256");
		long size = 0;
		//MimeType判定用の先頭も取る
		byte[] head = new byte[MimeType.HEAD_SIZE];
		int head_length = 0;
		try (OutputStream out = Files.newOutputStream(tmp_path)) {
			byte[] buffer = new byte[65536];
			int length;
			while ((length = in.read(buffer)) != -1) {
				out.write(buffer, 0, length);
				blake3.update(buffer, 0, length);
				sha256.update(buffer, 0, length);
				size += length;
				if (head_length < MimeType.HEAD_SIZE) {
					int copy_length = Math.min(length, MimeType.HEAD_SIZE - head_length);
					System.arraycopy(buffer, 0, head, head_length, copy_length);
					head_length += copy_length;
				}
			}
		}
		//DATA_FILE.MIMETYPEは実体の型として判定結果を入れる。
		//クライアント申告のContent-TypeはDATA_LINK側に残し、判定不能時のみ申告を借りる
		String entity_mimetype = MimeType.detect(head, head_length, key);
		if (MimeType.is_unknown(entity_mimetype)) {
			String declared = content_type.split(";")[0].trim().toLowerCase();
			if (declared.equals("application/octet-stream") == false && declared.equals("") == false) {
				entity_mimetype = declared;
			}
		}
		byte[] hash = new byte[32];
		blake3.doFinal(hash, 0);
		String etag = S3Auth.hex(hash);

		//署名対象のペイロードハッシュが実ハッシュなら照合する
		if (payload_hash != null && payload_hash.matches("[0-9a-fA-F]{64}")) {
			String actual = S3Auth.hex(sha256.digest());
			if (actual.equalsIgnoreCase(payload_hash) == false) {
				Files.deleteIfExists(tmp_path);
				throw new S3Exception("XAmzContentSHA256Mismatch", 400, "ペイロードのSHA-256が一致しません");
			}
		}

		synchronized (put_lock) {
			SQLC sql = SQL.new_connection();
			try {
				if (bucket_exists(sql, bucket) == false) {
					Files.deleteIfExists(tmp_path);
					throw new S3Exception("NoSuchBucket", 404, "バケットが存在しません");
				}

				//既存リンク（上書き対象）
				Map<String, SQLValue>[] link_select = sql.select_execute(
					"SELECT l.`ID`, l.`FILE` FROM `DATA_LINK` l JOIN `DATA_BUCKET` b ON b.`ID` = l.`BUCKET_ID` WHERE b.`NAME` = ? AND l.`NAME` = ?;",
					new Object[] { bucket, key }
				);
				Long old_file_id = null;
				Long link_id = null;
				if (link_select.length > 0) {
					link_id = long_value(link_select[0].get("ID"));
					if (link_select[0].get("FILE").is_null() == false) {
						old_file_id = long_value(link_select[0].get("FILE"));
					}
				}

				//重複排除
				Map<String, SQLValue>[] file_select = sql.select_execute(
					"SELECT `ID`, `MIMETYPE` FROM `DATA_FILE` WHERE `HASH` = ?;",
					new Object[] { hash }
				);
				long file_id;
				if (file_select.length > 0) {
					file_id = long_value(file_select[0].get("ID"));
					//tmpの削除はcommit後。commit前に消すとロールバック時に再試行の元が無くなる
					String mimetype = null;
					if (file_select[0].get("MIMETYPE").is_null() == false) mimetype = file_select[0].get("MIMETYPE").as_string();
					if (MimeType.is_unknown(mimetype) && MimeType.is_unknown(entity_mimetype) == false) {
						sql.update_execute("UPDATE `DATA_FILE` SET `MIMETYPE` = ? WHERE `ID` = ?;", new Object[] { entity_mimetype, file_id });
					}
				} else {
					file_id = SnowFlake.gen();
					sql.update_execute(
						"INSERT INTO `DATA_FILE` (`ID`, `COMPRESS`, `MIMETYPE`, `SIZE`, `HASH`) VALUES (?, ?, ?, ?, ?);",
						new Object[] { file_id, CompressType.None.v, entity_mimetype, size, hash }
					);
					//移動ではなく複写。commit前に落ちてもtmpが残り、孤児実体が残るだけで済む
					Files.copy(tmp_path, Config.Dir.Data.resolve(String.valueOf(file_id)), StandardCopyOption.REPLACE_EXISTING);
				}

				if (link_id == null) {
					link_id = SnowFlake.gen();
					sql.update_execute(
						"INSERT INTO `DATA_LINK` (`ID`, `FILE`, `IS_PROCESSED`, `IS_DELETED`, `IS_PUBLIC`, `BUCKET_ID`, `NAME`) VALUES (?, ?, 1, 0, ?, (SELECT `ID` FROM `DATA_BUCKET` WHERE `NAME` = ?), ?);",
						new Object[] { link_id, file_id, is_public, bucket, key }
					);
				} else {
					sql.update_execute(
						"UPDATE `DATA_LINK` SET `FILE` = ?, `IS_PROCESSED` = 1, `IS_DELETED` = 0, `IS_PUBLIC` = ? WHERE `ID` = ?;",
						new Object[] { file_id, is_public, link_id }
					);
				}
				//S3メタデータは別テーブル。全てNULLなら行自体を持たない
				if (content_type == null && cache_control == null && content_disposition == null && content_encoding == null) {
					sql.update_execute("DELETE FROM `DATA_LINK_METADATA` WHERE `LINK_ID` = ? LIMIT 1;", new Object[] { link_id });
				} else {
					sql.update_execute(
						"INSERT INTO `DATA_LINK_METADATA` (`LINK_ID`, `CONTENT_TYPE`, `CACHE_CONTROL`, `CONTENT_DISPOSITION`, `CONTENT_ENCODING`) VALUES (?, ?, ?, ?, ?) ON DUPLICATE KEY UPDATE `CONTENT_TYPE` = VALUES(`CONTENT_TYPE`), `CACHE_CONTROL` = VALUES(`CACHE_CONTROL`), `CONTENT_DISPOSITION` = VALUES(`CONTENT_DISPOSITION`), `CONTENT_ENCODING` = VALUES(`CONTENT_ENCODING`);",
						new Object[] { link_id, content_type, cache_control, content_disposition, content_encoding }
					);
				}
				sql.commit();

				//commit後にtmpを消す（重複排除・新規登録とも）。未処理だった旧tmpもここで消す。
				//消せなくてもPut自体は成功扱いにする
				try {
					Files.deleteIfExists(tmp_path);
					Files.deleteIfExists(Config.Dir.Tmp.resolve(String.valueOf(link_id)));
				} catch (Exception ex) {
					ex.printStackTrace();
				}

				//テキストならFilerWorkerの圧縮キューへ（対象判定はワーカー側）
				FilerWorker.add_compress_queue(file_id);

				//上書きで参照が無くなった旧実体の後始末
				if (old_file_id != null && old_file_id.longValue() != file_id) {
					cleanup_file(sql, old_file_id.longValue());
				}
			} catch (S3Exception ex) {
				sql.rollback();
				throw ex;
			} catch (Exception ex) {
				sql.rollback();
				Files.deleteIfExists(tmp_path);
				throw ex;
			} finally {
				sql.close();
			}
		}

		return etag;
	}

	//Multipart Upload（Misskeyのlib-storage Upload対応）

	private static void create_multipart(HttpExchange exchange, String bucket, String key, String request_id) throws Exception {
		SQLC sql = SQL.new_connection();
		try {
			if (bucket_exists(sql, bucket) == false) {
				throw new S3Exception("NoSuchBucket", 404, "バケットが存在しません");
			}
		} finally {
			sql.close();
		}
		exchange.getRequestBody().readAllBytes();
		String upload_id = UUID.randomUUID().toString();
		MultipartSession session = new MultipartSession();
		session.bucket = bucket;
		session.key = key;
		session.is_public = is_public_acl(header_first(exchange, "x-amz-acl"));
		session.content_type = header_first(exchange, "content-type");
		session.cache_control = header_first(exchange, "cache-control");
		session.content_disposition = header_first(exchange, "content-disposition");
		session.content_encoding = clean_content_encoding(header_first(exchange, "content-encoding"));
		multipart_session_map.put(upload_id, session);

		String xml = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>"
			+ "<InitiateMultipartUploadResult xmlns=\"" + XMLNS + "\">"
			+ "<Bucket>" + xml_escape(bucket) + "</Bucket>"
			+ "<Key>" + xml_escape(key) + "</Key>"
			+ "<UploadId>" + upload_id + "</UploadId>"
			+ "</InitiateMultipartUploadResult>";
		send_xml(exchange, 200, xml, request_id);
	}

	private static MultipartSession multipart_session(String upload_id) throws S3Exception {
		MultipartSession session = multipart_session_map.get(upload_id);
		if (session == null) {
			throw new S3Exception("NoSuchUpload", 404, "アップロードが存在しません");
		}
		return session;
	}

	private static Path part_path(String upload_id, int part_number) {
		return Config.Dir.Tmp.resolve("mpu-" + upload_id + "-" + part_number);
	}

	private static void upload_part(HttpExchange exchange, String bucket, String key, Map<String, String> query_map, String request_id) throws Exception {
		String upload_id = query_map.get("uploadId");
		multipart_session(upload_id);
		int part_number;
		try {
			part_number = Integer.parseInt(query_map.get("partNumber"));
		} catch (Exception ex) {
			throw new S3Exception("InvalidArgument", 400, "partNumberが不正です");
		}
		InputStream in = exchange.getRequestBody();
		String content_encoding = header_first(exchange, "content-encoding");
		if (content_encoding != null && content_encoding.contains("aws-chunked")) {
			in = S3Auth.aws_chunked_stream(in);
		}
		Blake3Digest blake3 = new Blake3Digest(256);
		try (OutputStream out = Files.newOutputStream(part_path(upload_id, part_number))) {
			byte[] buffer = new byte[65536];
			int length;
			while ((length = in.read(buffer)) != -1) {
				out.write(buffer, 0, length);
				blake3.update(buffer, 0, length);
			}
		}
		byte[] hash = new byte[32];
		blake3.doFinal(hash, 0);
		exchange.getResponseHeaders().set("ETag", "\"" + S3Auth.hex(hash) + "\"");
		send_empty(exchange, 200, request_id);
	}

	private static void complete_multipart(HttpExchange exchange, String bucket, String key, Map<String, String> query_map, String request_id) throws Exception {
		String upload_id = query_map.get("uploadId");
		MultipartSession session = multipart_session(upload_id);
		String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
		Matcher matcher = Pattern.compile("<PartNumber>(\\d+)</PartNumber>").matcher(body);
		List<Integer> part_number_list = new ArrayList<>();
		while (matcher.find()) {
			part_number_list.add(Integer.parseInt(matcher.group(1)));
		}
		if (part_number_list.isEmpty()) {
			throw new S3Exception("MalformedXML", 400, "パートが指定されていません");
		}
		java.util.Collections.sort(part_number_list);

		Path joined_path = Config.Dir.Tmp.resolve("mpu-joined-" + upload_id);
		try (OutputStream out = Files.newOutputStream(joined_path)) {
			for (int part_number : part_number_list) {
				Path path = part_path(upload_id, part_number);
				if (Files.exists(path) == false) {
					throw new S3Exception("InvalidPart", 400, "パートが存在しません: " + part_number);
				}
				Files.copy(path, out);
			}
		}
		String etag;
		try (InputStream in = Files.newInputStream(joined_path)) {
			etag = store_object(session.bucket, session.key, in, session.is_public, session.content_type, session.cache_control,
				session.content_disposition, session.content_encoding, null);
		} finally {
			Files.deleteIfExists(joined_path);
		}
		for (int part_number : part_number_list) {
			Files.deleteIfExists(part_path(upload_id, part_number));
		}
		multipart_session_map.remove(upload_id);

		String xml = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>"
			+ "<CompleteMultipartUploadResult xmlns=\"" + XMLNS + "\">"
			+ "<Location>/" + xml_escape(bucket) + "/" + xml_escape(key) + "</Location>"
			+ "<Bucket>" + xml_escape(bucket) + "</Bucket>"
			+ "<Key>" + xml_escape(key) + "</Key>"
			+ "<ETag>\"" + etag + "\"</ETag>"
			+ "</CompleteMultipartUploadResult>";
		send_xml(exchange, 200, xml, request_id);
	}

	private static void abort_multipart(HttpExchange exchange, Map<String, String> query_map, String request_id) throws Exception {
		String upload_id = query_map.get("uploadId");
		multipart_session(upload_id);
		multipart_session_map.remove(upload_id);
		try (java.util.stream.Stream<Path> stream = Files.list(Config.Dir.Tmp)) {
			for (Path path : (Iterable<Path>)stream::iterator) {
				if (path.getFileName().toString().startsWith("mpu-" + upload_id + "-")) {
					Files.deleteIfExists(path);
				}
			}
		}
		send_empty(exchange, 204, request_id);
	}

	private static void list_parts(HttpExchange exchange, String bucket, String key, Map<String, String> query_map, String request_id) throws Exception {
		String upload_id = query_map.get("uploadId");
		multipart_session(upload_id);
		StringBuilder sb = new StringBuilder();
		sb.append("<?xml version=\"1.0\" encoding=\"UTF-8\"?>");
		sb.append("<ListPartsResult xmlns=\"").append(XMLNS).append("\">");
		sb.append("<Bucket>").append(xml_escape(bucket)).append("</Bucket>");
		sb.append("<Key>").append(xml_escape(key)).append("</Key>");
		sb.append("<UploadId>").append(xml_escape(upload_id)).append("</UploadId>");
		TreeMap<Integer, Path> part_map = new TreeMap<>();
		try (java.util.stream.Stream<Path> stream = Files.list(Config.Dir.Tmp)) {
			for (Path path : (Iterable<Path>)stream::iterator) {
				String name = path.getFileName().toString();
				String prefix = "mpu-" + upload_id + "-";
				if (name.startsWith(prefix)) {
					try {
						part_map.put(Integer.parseInt(name.substring(prefix.length())), path);
					} catch (NumberFormatException ex) {
						//無視
					}
				}
			}
		}
		for (Map.Entry<Integer, Path> entry : part_map.entrySet()) {
			sb.append("<Part><PartNumber>").append(entry.getKey()).append("</PartNumber>");
			sb.append("<LastModified>").append(ISO_DATE.format(Files.getLastModifiedTime(entry.getValue()).toInstant())).append("</LastModified>");
			sb.append("<ETag>\"part-").append(entry.getKey()).append("\"</ETag>");
			sb.append("<Size>").append(Files.size(entry.getValue())).append("</Size></Part>");
		}
		sb.append("<IsTruncated>false</IsTruncated></ListPartsResult>");
		send_xml(exchange, 200, sb.toString(), request_id);
	}

	private static void cleanup_file(SQLC sql, long file_id) {
		try {
			Map<String, SQLValue>[] select = sql.select_execute(
				"SELECT `ID` FROM `DATA_LINK` WHERE `FILE` = ? LIMIT 1;",
				new Object[] { file_id }
			);
			if (select.length == 0) {
				sql.update_execute("DELETE FROM `DATA_FILE` WHERE `ID` = ? LIMIT 1;", new Object[] { file_id });
				sql.commit();
				Files.deleteIfExists(Compress.entity_path(file_id, CompressType.None));
				Files.deleteIfExists(Compress.entity_path(file_id, CompressType.Zstd));
			}
		} catch (Exception ex) {
			ex.printStackTrace();
		}
	}

	private static LinkInfo find_object(String bucket, String key) throws Exception {
		SQLC sql = SQL.new_connection();
		try {
			if (bucket_exists(sql, bucket) == false) {
				throw new S3Exception("NoSuchBucket", 404, "バケットが存在しません");
			}
			Map<String, SQLValue>[] select = sql.select_execute(
				"SELECT l.`ID` AS LINK_ID, l.`FILE` AS FILE_ID, l.`IS_PROCESSED` AS PROCESSED, l.`NAME` AS NAME, "
				+ "f.`SIZE` AS SIZE, f.`HASH` AS HASH, f.`MIMETYPE` AS MIMETYPE, f.`COMPRESS` AS COMPRESS, m.`CONTENT_TYPE` AS CONTENT_TYPE, m.`CACHE_CONTROL` AS CACHE_CONTROL, m.`CONTENT_DISPOSITION` AS CONTENT_DISPOSITION, m.`CONTENT_ENCODING` AS CONTENT_ENCODING "
				+ "FROM `DATA_LINK` l JOIN `DATA_BUCKET` b ON b.`ID` = l.`BUCKET_ID` LEFT JOIN `DATA_FILE` f ON f.`ID` = l.`FILE` LEFT JOIN `DATA_LINK_METADATA` m ON m.`LINK_ID` = l.`ID` "
				+ "WHERE b.`NAME` = ? AND l.`NAME` = ? AND l.`IS_DELETED` = 0;",
				new Object[] { bucket, key }
			);
			if (select.length == 0) {
				throw new S3Exception("NoSuchKey", 404, "キーが存在しません");
			}
			LinkInfo info = row_to_info(select[0]);
			//S3はクライアント申告のメタデータを返すのが本来の形なので、申告を優先する。
			//unknown・空文字はContent-Typeとして出さない。申告が無ければ判定済みMIMETYPE、それも無ければoctet-stream
			if (select[0].get("MIMETYPE").is_null() == false && MimeType.is_unknown(select[0].get("MIMETYPE").as_string()) == false) {
				info.mimetype = select[0].get("MIMETYPE").as_string();
			}
			if (select[0].get("CONTENT_TYPE").is_null() == false && MimeType.is_unknown(select[0].get("CONTENT_TYPE").as_string()) == false) {
				info.mimetype = select[0].get("CONTENT_TYPE").as_string();
			}
			//AVIF実体は配信形式（WebPまたはJPEG）へ再エンコードして返すので、
			//申告（変換前のHEIC等）ではなくMIMETYPE列の配信形式を優先する
			if ((info.compress == CompressType.Avif || info.compress == CompressType.AvifLossless)
				&& select[0].get("MIMETYPE").is_null() == false
				&& MimeType.is_unknown(select[0].get("MIMETYPE").as_string()) == false) {
				info.mimetype = select[0].get("MIMETYPE").as_string();
			}
			if (select[0].get("CACHE_CONTROL").is_null() == false) info.cache_control = select[0].get("CACHE_CONTROL").as_string();
			if (select[0].get("CONTENT_DISPOSITION").is_null() == false) info.content_disposition = select[0].get("CONTENT_DISPOSITION").as_string();
			if (select[0].get("CONTENT_ENCODING").is_null() == false) info.content_encoding = select[0].get("CONTENT_ENCODING").as_string();
			return info;
		} finally {
			sql.close();
		}
	}

	private static void get_object(HttpExchange exchange, String bucket, String key, boolean head_only, String request_id) throws Exception {
		//圧縮ワーカーはCOMPRESS列のcommit後に素の実体を消すため、DBを読んだ直後に
		//実体が圧縮済み（_CP）へ切り替わって素が消えることがある。実体が無ければ
		//DBを読み直して1回だけ再試行し、それでも無ければNoSuchKeyにする
		for (int attempt = 0; attempt < 2; attempt++) {
			try {
				//展開結果はキャッシュに残すので、ここでは消さない
				get_object_inner(exchange, bucket, key, head_only, request_id);
				return;
			} catch (FileNotFoundException ex) {
				//応答ヘッダーを送る前の実体消失だけがここに来る（get_object_inner側で保証）
				if (attempt == 1) {
					Main.logger.print(SeverityLevel.Error, "[ S3 ] オブジェクトの実体がありません: " + ex.getMessage());
					throw new S3Exception("NoSuchKey", 404, "実体ファイルがありません");
				}
			}
		}
	}

	private static void get_object_inner(HttpExchange exchange, String bucket, String key, boolean head_only, String request_id) throws Exception {
		LinkInfo info = find_object(bucket, key);
		if (Files.exists(info.path) == false) {
			//圧縮確定で実体が切り替わった可能性があるので、呼び出し側で読み直させる
			throw new FileNotFoundException(info.path.toString());
		}
		//圧縮済みは解凍後のサイズ（SIZE列）で返す。Rangeも解凍後に対して効く。
		//JPEG XL実体は非可逆で、配信時にJPEGへ再エンコードした一時ファイルから送る
		Path served_path = info.path;
		CompressType served_type = info.compress;
		long total = info.size;
		if (info.compress == CompressType.JpegXl && head_only == false) {
			served_path = Compress.decode_cached(info.path, info.compress, info.mimetype);
			served_type = CompressType.None;
			total = Files.size(served_path);
		} else if (info.compress == CompressType.Avif && head_only == false) {
			//MIMETYPE列が配信形式（WebPまたはJPEG）を示す
			served_path = Compress.decode_cached(info.path, info.compress, info.mimetype);
			served_type = CompressType.None;
			total = Files.size(served_path);
		} else if (info.compress == CompressType.AvifLossless && head_only == false) {
			//MIMETYPE列が元の形式（PNG・WebP・BMP）を示す
			served_path = Compress.decode_cached(info.path, info.compress, info.mimetype);
			served_type = CompressType.None;
			total = Files.size(served_path);
		}
		long start = 0;
		long end = total - 1;
		boolean range = false;
		String range_header = header_first(exchange, "range");
		if (range_header != null && range_header.startsWith("bytes=") && head_only == false) {
			String spec = range_header.substring("bytes=".length()).trim();
			int dash = spec.indexOf('-');
			if (dash >= 0) {
				try {
					String start_text = spec.substring(0, dash).trim();
					String end_text = spec.substring(dash + 1).trim();
					if (start_text.equals("")) {
						long suffix = Long.parseLong(end_text);
						start = Math.max(0, total - suffix);
					} else {
						start = Long.parseLong(start_text);
						if (end_text.equals("") == false) end = Long.parseLong(end_text);
					}
					if (start > end || start >= total) {
						exchange.getResponseHeaders().set("Content-Range", "bytes */" + total);
						throw new S3Exception("InvalidObjectState", 416, "Rangeが不正です");
					}
					if (end >= total) end = total - 1;
					range = true;
				} catch (NumberFormatException ex) {
					range = false;
					start = 0;
					end = total - 1;
				}
			}
		}
		long length = 0;
		if (total > 0) length = end - start + 1;

		exchange.getResponseHeaders().set("Content-Type", info.mimetype);
		if (info.cache_control != null) exchange.getResponseHeaders().set("Cache-Control", info.cache_control);
		if (info.content_disposition != null) exchange.getResponseHeaders().set("Content-Disposition", info.content_disposition);
		if (info.content_encoding != null) exchange.getResponseHeaders().set("Content-Encoding", info.content_encoding);
		exchange.getResponseHeaders().set("ETag", "\"" + info.etag + "\"");
		exchange.getResponseHeaders().set("Accept-Ranges", "bytes");
		exchange.getResponseHeaders().set("Last-Modified",
			DateTimeFormatter.RFC_1123_DATE_TIME.withZone(ZoneOffset.UTC).format(last_modified(info)));
		exchange.getResponseHeaders().set("x-amz-request-id", request_id);
		if (range) {
			exchange.getResponseHeaders().set("Content-Range", "bytes " + start + "-" + end + "/" + total);
		}

		if (head_only) {
			if (Files.exists(info.path) == false) {
				throw new FileNotFoundException(info.path.toString());
			}
			exchange.getResponseHeaders().set("Content-Length", String.valueOf(total));
			exchange.sendResponseHeaders(200, -1);
			return;
		}
		//実体は応答ヘッダーを送る前に開く。開く時点で無ければFileNotFoundExceptionで
		//呼び出し側へ戻し、DBを読み直して再試行させる
		try (InputStream in = Compress.open_input(served_path, served_type)) {
			int status = 200;
			if (range) status = 206;
			exchange.sendResponseHeaders(status, length);
			try (OutputStream out = exchange.getResponseBody()) {
				in.skipNBytes(start);
				byte[] buffer = new byte[65536];
				long remain = length;
				while (remain > 0) {
					int read = in.read(buffer, 0, (int)Math.min(buffer.length, remain));
					if (read < 0) break;
					out.write(buffer, 0, read);
					remain -= read;
				}
			}
		} catch (IOException ex) {
			if (is_client_disconnect(ex) == false) throw ex;
			//動画のRange切り替え等でクライアントが切るのは正常挙動なので何も出さない
		}
	}

	private static void delete_object(String bucket, String key) throws Exception {
		SQLC sql = SQL.new_connection();
		try {
			Map<String, SQLValue>[] select = sql.select_execute(
				"SELECT l.`ID`, l.`FILE`, l.`IS_DELETED` FROM `DATA_LINK` l JOIN `DATA_BUCKET` b ON b.`ID` = l.`BUCKET_ID` WHERE b.`NAME` = ? AND l.`NAME` = ?;",
				new Object[] { bucket, key }
			);
			if (select.length == 0) return;
			long link_id = long_value(select[0].get("ID"));
			if (select[0].get("FILE").is_null()) {
				//未処理リンクはワーカーが扱えないので直接消す
				sql.update_execute("DELETE FROM `DATA_LINK` WHERE `ID` = ? LIMIT 1;", new Object[] { link_id });
				sql.commit();
				Files.deleteIfExists(Config.Dir.Tmp.resolve(String.valueOf(link_id)));
				return;
			}
			if (bool_value(select[0].get("IS_DELETED")) == false) {
				sql.update_execute("UPDATE `DATA_LINK` SET `IS_DELETED` = 1 WHERE `ID` = ?;", new Object[] { link_id });
				sql.commit();
			}
			FilerWorker.add_delete_queue(link_id);
		} finally {
			sql.close();
		}
	}

	private static void delete_objects(HttpExchange exchange, String bucket, String request_id) throws Exception {
		String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
		boolean quiet = body.contains("<Quiet>true</Quiet>");
		Matcher matcher = Pattern.compile("<Key>(.*?)</Key>", Pattern.DOTALL).matcher(body);

		StringBuilder sb = new StringBuilder();
		sb.append("<?xml version=\"1.0\" encoding=\"UTF-8\"?>");
		sb.append("<DeleteResult xmlns=\"").append(XMLNS).append("\">");
		while (matcher.find()) {
			String key = xml_unescape(matcher.group(1));
			try {
				delete_object(bucket, key);
				if (quiet == false) {
					sb.append("<Deleted><Key>").append(xml_escape(key)).append("</Key></Deleted>");
				}
			} catch (Exception ex) {
				sb.append("<Error><Key>").append(xml_escape(key)).append("</Key>");
				sb.append("<Code>InternalError</Code><Message>").append(xml_escape(String.valueOf(ex.getMessage()))).append("</Message></Error>");
			}
		}
		sb.append("</DeleteResult>");
		send_xml(exchange, 200, sb.toString(), request_id);
	}

	//共通

	private static LinkInfo row_to_info(Map<String, SQLValue> row) throws Exception {
		LinkInfo info = new LinkInfo();
		info.link_id = long_value(row.get("LINK_ID"));
		info.name = row.get("NAME").as_string();
		info.processed = bool_value(row.get("PROCESSED"));
		info.mimetype = "application/octet-stream";
		if (row.get("FILE_ID").is_null() == false && info.processed) {
			info.file_id = long_value(row.get("FILE_ID"));
			if (row.get("COMPRESS").is_null() == false) info.compress = CompressType.from_value((int)long_value(row.get("COMPRESS")));
			info.path = Compress.entity_path(info.file_id, info.compress);
			if (row.get("SIZE").is_null() == false) info.size = long_value(row.get("SIZE"));
			if (row.get("HASH").is_null() == false) info.etag = S3Auth.hex(row.get("HASH").as_byte());
		} else {
			//未処理リンクはtmp実体をそのまま見せる
			info.path = Config.Dir.Tmp.resolve(String.valueOf(info.link_id));
			if (Files.exists(info.path)) info.size = Files.size(info.path);
			info.etag = "link-" + info.link_id;
		}
		if (info.etag == null) info.etag = "link-" + info.link_id;
		return info;
	}

	private static Instant last_modified(LinkInfo info) {
		try {
			return Files.getLastModifiedTime(info.path).toInstant();
		} catch (Exception ex) {
			return Instant.EPOCH;
		}
	}

	private static long long_value(SQLValue value) {
		Object object = value.as_object();
		if (object instanceof Number) return ((Number)object).longValue();
		//BOOLEAN列はBooleanで返る（文字列化すると"true"/"false"になる）
		if (object instanceof Boolean) {
			if (((Boolean)object).booleanValue()) return 1;
			return 0;
		}
		return Long.parseLong(String.valueOf(object));
	}

	private static boolean bool_value(SQLValue value) {
		Object object = value.as_object();
		if (object instanceof Boolean) return ((Boolean)object).booleanValue();
		if (object instanceof Number) return ((Number)object).longValue() != 0;
		return "1".equals(String.valueOf(object)) || "true".equalsIgnoreCase(String.valueOf(object));
	}

	private static String header_first(HttpExchange exchange, String name) {
		List<String> list = exchange.getRequestHeaders().get(name);
		if (list == null || list.isEmpty()) return null;
		return list.get(0);
	}

	private static String decode_path(String raw_path) {
		if (raw_path == null) return "";
		String[] segment_list = raw_path.split("/", -1);
		StringBuilder sb = new StringBuilder();
		for (int i = 0; i < segment_list.length; i++) {
			if (i > 0) sb.append("/");
			sb.append(S3Auth.url_decode(segment_list[i]));
		}
		return sb.toString();
	}

	private static String escape_like(String text) {
		return text.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_");
	}

	private static String encode_key(String key, boolean url_encoding) {
		if (url_encoding == false) return key;
		return S3Auth.uri_encode(key, false);
	}

	public static String xml_escape(String text) {
		if (text == null) return "";
		return text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
			.replace("\"", "&quot;").replace("'", "&apos;");
	}

	private static String xml_unescape(String text) {
		return text.replace("&lt;", "<").replace("&gt;", ">").replace("&quot;", "\"")
			.replace("&apos;", "'").replace("&amp;", "&");
	}

	private static void send_xml(HttpExchange exchange, int status, String xml, String request_id) throws IOException {
		byte[] body = xml.getBytes(StandardCharsets.UTF_8);
		exchange.getResponseHeaders().set("Content-Type", "application/xml");
		exchange.getResponseHeaders().set("x-amz-request-id", request_id);
		exchange.sendResponseHeaders(status, body.length);
		try (OutputStream out = exchange.getResponseBody()) {
			out.write(body);
		}
	}

	private static void send_empty(HttpExchange exchange, int status, String request_id) throws IOException {
		exchange.getResponseHeaders().set("x-amz-request-id", request_id);
		exchange.sendResponseHeaders(status, -1);
	}

	//クライアント切断によるIOExceptionか。配信中のBroken pipe等は異常ではない
	private static boolean is_client_disconnect(IOException ex) {
		String message = String.valueOf(ex.getMessage());
		return message.contains("Broken pipe") || message.contains("Connection reset");
	}

	private static void send_error_quiet(HttpExchange exchange, int status, String code, String message, String request_id) {
		try {
			String xml = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>"
				+ "<Error><Code>" + xml_escape(code) + "</Code>"
				+ "<Message>" + xml_escape(message) + "</Message>"
				+ "<RequestId>" + request_id + "</RequestId>"
				+ "<HostId>rumiserver</HostId></Error>";
			//HEADでは本文を返せない
			if (exchange.getRequestMethod().equals("HEAD")) {
				exchange.getResponseHeaders().set("x-amz-request-id", request_id);
				exchange.sendResponseHeaders(status, -1);
				return;
			}
			send_xml(exchange, status, xml, request_id);
		} catch (Exception ex) {
			//送信失敗は握り潰す（接続が切れている等）
		}
	}
}
