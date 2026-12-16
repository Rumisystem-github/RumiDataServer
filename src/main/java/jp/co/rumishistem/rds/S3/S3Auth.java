package jp.co.rumishistem.rds.S3;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

/**
 * AWS Signature Version 4の検証。
 * Authorizationヘッダー方式とpresigned URL方式の両方に対応する。
 */
public class S3Auth {
	public static class Result {
		public String access_key;
		public String region;
		public String payload_hash;
		public boolean presigned;
		String canonical_request;
		String amz_date;
		String scope_date;
		String signature;
	}

	public static class AuthException extends Exception {
		public final String code;
		public final int status;

		public AuthException(String code, int status, String message) {
			super(message);
			this.code = code;
			this.status = status;
		}
	}

	private final static DateTimeFormatter AMZ_DATE = DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'").withZone(ZoneOffset.UTC);

	/**
     * 署名に必要な情報を取り出す。シークレットの照合は呼び出し側が
     * アクセスキーでDBを引いてからverify_signature()で行う。
     */
	public static Result parse(String method, String raw_path, String raw_query, Map<String, List<String>> header_map) throws AuthException {
		Map<String, String> query_map = parse_query(raw_query);
		String authorization = header_first(header_map, "authorization");

		if (authorization != null && authorization.startsWith("AWS4-HMAC-SHA256")) {
			return parse_header(method, raw_path, raw_query, header_map, authorization);
		}
		if (query_map.containsKey("X-Amz-Signature")) {
			return parse_presigned(method, raw_path, raw_query, header_map, query_map);
		}
		throw new AuthException("AccessDenied", 403, "認証情報がありません");
	}

	private static Result parse_header(String method, String raw_path, String raw_query, Map<String, List<String>> header_map, String authorization) throws AuthException {
		Map<String, String> part_map = new HashMap<>();
		String body = authorization.substring("AWS4-HMAC-SHA256".length()).trim();
		for (String part : body.split(",")) {
			int index = part.indexOf('=');
			if (index < 0) continue;
			part_map.put(part.substring(0, index).trim(), part.substring(index + 1).trim());
		}

		String credential = part_map.get("Credential");
		String signed_header = part_map.get("SignedHeaders");
		String signature = part_map.get("Signature");
		if (credential == null || signed_header == null || signature == null) {
			throw new AuthException("AuthorizationHeaderMalformed", 400, "Authorizationヘッダーが不正です");
		}

		String[] scope = credential.split("/");
		if (scope.length != 5 || scope[3].equals("s3") == false || scope[4].equals("aws4_request") == false) {
			throw new AuthException("AuthorizationHeaderMalformed", 400, "Credentialスコープが不正です");
		}

		String amz_date = header_first(header_map, "x-amz-date");
		if (amz_date == null) amz_date = header_first(header_map, "date");
		check_date(amz_date, scope[1]);

		String payload_hash = header_first(header_map, "x-amz-content-sha256");
		if (payload_hash == null) payload_hash = "UNSIGNED-PAYLOAD";

		String canonical = canonical_request(method, raw_path, raw_query, header_map, signed_header, payload_hash, null);

		Result result = new Result();
		result.access_key = scope[0];
		result.region = scope[2];
		result.payload_hash = payload_hash;
		result.presigned = false;
		result.canonical_request = canonical;
		result.amz_date = amz_date;
		result.scope_date = scope[1];
		result.signature = signature;
		return result;
	}

	private static Result parse_presigned(String method, String raw_path, String raw_query, Map<String, List<String>> header_map, Map<String, String> query_map) throws AuthException {
		if ("AWS4-HMAC-SHA256".equals(query_map.get("X-Amz-Algorithm")) == false) {
			throw new AuthException("AuthorizationQueryParametersError", 400, "X-Amz-Algorithmが不正です");
		}
		String credential = query_map.get("X-Amz-Credential");
		String amz_date = query_map.get("X-Amz-Date");
		String expires = query_map.get("X-Amz-Expires");
		String signed_header = query_map.get("X-Amz-SignedHeaders");
		String signature = query_map.get("X-Amz-Signature");
		if (credential == null || amz_date == null || expires == null || signed_header == null || signature == null) {
			throw new AuthException("AuthorizationQueryParametersError", 400, "presigned URLのパラメータが不足しています");
		}

		String[] scope = credential.split("/");
		if (scope.length != 5 || scope[3].equals("s3") == false || scope[4].equals("aws4_request") == false) {
			throw new AuthException("AuthorizationQueryParametersError", 400, "Credentialスコープが不正です");
		}

		long expire_second;
		try {
			expire_second = Long.parseLong(expires);
		} catch (NumberFormatException ex) {
			throw new AuthException("AuthorizationQueryParametersError", 400, "X-Amz-Expiresが不正です");
		}
		Instant start = parse_amz_date(amz_date);
		Instant now = Instant.now();
		if (now.isBefore(start.minusSeconds(900)) || now.isAfter(start.plusSeconds(expire_second))) {
			throw new AuthException("AccessDenied", 403, "presigned URLの有効期限が切れています");
		}
		if (scope[1].equals(amz_date.substring(0, 8)) == false) {
			throw new AuthException("AuthorizationQueryParametersError", 400, "Credentialの日付が一致しません");
		}

		String canonical = canonical_request(method, raw_path, raw_query, header_map, signed_header, "UNSIGNED-PAYLOAD", "X-Amz-Signature");

		Result result = new Result();
		result.access_key = scope[0];
		result.region = scope[2];
		result.payload_hash = "UNSIGNED-PAYLOAD";
		result.presigned = true;
		result.canonical_request = canonical;
		result.amz_date = amz_date;
		result.scope_date = scope[1];
		result.signature = signature;
		return result;
	}

	/**
     * DBから引いたシークレットで署名を照合する。
     * SigV4はシークレットそのものから鍵を導出するため、
     * シークレットは平文（または復号可能な形）で保持する必要がある。
     */
	public static boolean verify_signature(Result result, String secret_key) {
		try {
			String string_to_sign = "AWS4-HMAC-SHA256\n"
				+ result.amz_date + "\n"
				+ result.scope_date + "/" + result.region + "/s3/aws4_request\n"
				+ hex(sha256(result.canonical_request.getBytes(StandardCharsets.UTF_8)));

			byte[] k_date = hmac(("AWS4" + secret_key).getBytes(StandardCharsets.UTF_8), result.scope_date);
			byte[] k_region = hmac(k_date, result.region);
			byte[] k_service = hmac(k_region, "s3");
			byte[] k_signing = hmac(k_service, "aws4_request");
			String expected = hex(hmac(k_signing, string_to_sign));

			return MessageDigest.isEqual(
				expected.getBytes(StandardCharsets.UTF_8),
				result.signature.toLowerCase().getBytes(StandardCharsets.UTF_8)
			);
		} catch (Exception ex) {
			return false;
		}
	}

	private static String canonical_request(String method, String raw_path, String raw_query, Map<String, List<String>> header_map, String signed_header, String payload_hash, String exclude_query_key) {
		StringBuilder sb = new StringBuilder();
		sb.append(method).append("\n");
		sb.append(canonical_uri(raw_path)).append("\n");
		sb.append(canonical_query(raw_query, exclude_query_key)).append("\n");

		String[] header_name_list = signed_header.split(";");
		for (String name : header_name_list) {
			String value = header_first(header_map, name.trim().toLowerCase());
			if (value == null) value = "";
			sb.append(name.trim().toLowerCase()).append(":").append(value.trim().replaceAll("\\s+", " ")).append("\n");
		}
		sb.append("\n");
		sb.append(signed_header).append("\n");
		sb.append(payload_hash);
		return sb.toString();
	}

	private static String canonical_uri(String raw_path) {
		if (raw_path == null || raw_path.equals("")) return "/";
		String[] segment_list = raw_path.split("/", -1);
		StringBuilder sb = new StringBuilder();
		for (int i = 0; i < segment_list.length; i++) {
			if (i > 0) sb.append("/");
			sb.append(uri_encode(url_decode(segment_list[i]), false));
		}
		if (sb.length() == 0) return "/";
		return sb.toString();
	}

	private static String canonical_query(String raw_query, String exclude_key) {
		if (raw_query == null || raw_query.equals("")) return "";
		TreeMap<String, List<String>> map = new TreeMap<>();
		for (String pair : raw_query.split("&")) {
			if (pair.equals("")) continue;
			int index = pair.indexOf('=');
			String key;
			String value;
			if (index < 0) {
				key = url_decode(pair);
				value = "";
			} else {
				key = url_decode(pair.substring(0, index));
				value = url_decode(pair.substring(index + 1));
			}
			if (exclude_key != null && key.equals(exclude_key)) continue;
			List<String> list = map.get(key);
			if (list == null) {
				list = new ArrayList<>();
				map.put(key, list);
			}
			list.add(value);
		}

		StringBuilder sb = new StringBuilder();
		for (Map.Entry<String, List<String>> entry : map.entrySet()) {
			List<String> value_list = entry.getValue();
			Collections.sort(value_list);
			for (String value : value_list) {
				if (sb.length() > 0) sb.append("&");
				sb.append(uri_encode(entry.getKey(), true)).append("=").append(uri_encode(value, true));
			}
		}
		return sb.toString();
	}

	public static Map<String, String> parse_query(String raw_query) {
		Map<String, String> map = new HashMap<>();
		if (raw_query == null || raw_query.equals("")) return map;
		for (String pair : raw_query.split("&")) {
			if (pair.equals("")) continue;
			int index = pair.indexOf('=');
			if (index < 0) {
				map.put(url_decode(pair), "");
			} else {
				map.put(url_decode(pair.substring(0, index)), url_decode(pair.substring(index + 1)));
			}
		}
		return map;
	}

	public static String url_decode(String text) {
		try {
			return URLDecoder.decode(text.replace("+", "%2B"), StandardCharsets.UTF_8);
		} catch (Exception ex) {
			return text;
		}
	}

	public static String uri_encode(String text, boolean encode_slash) {
		StringBuilder sb = new StringBuilder();
		for (byte b : text.getBytes(StandardCharsets.UTF_8)) {
			int c = b & 0xFF;
			boolean unreserved = (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9')
				|| c == '-' || c == '_' || c == '.' || c == '~';
			if (unreserved || (c == '/' && encode_slash == false)) {
				sb.append((char)c);
			} else {
				sb.append(String.format("%%%02X", c));
			}
		}
		return sb.toString();
	}

	private static String header_first(Map<String, List<String>> header_map, String name) {
		for (Map.Entry<String, List<String>> entry : header_map.entrySet()) {
			if (entry.getKey().equalsIgnoreCase(name)) {
				if (entry.getValue().isEmpty()) return null;
				return entry.getValue().get(0);
			}
		}
		return null;
	}

	private static void check_date(String amz_date, String scope_date) throws AuthException {
		if (amz_date == null) {
			throw new AuthException("AccessDenied", 403, "日付ヘッダーがありません");
		}
		Instant instant = parse_amz_date(amz_date);
		long diff = Math.abs(Instant.now().getEpochSecond() - instant.getEpochSecond());
		if (diff > 900) {
			throw new AuthException("RequestTimeTooSkewed", 403, "リクエスト時刻がずれています");
		}
		if (scope_date.equals(amz_date.substring(0, 8)) == false) {
			throw new AuthException("AuthorizationHeaderMalformed", 400, "Credentialの日付が一致しません");
		}
	}

	private static Instant parse_amz_date(String amz_date) throws AuthException {
		try {
			return Instant.from(AMZ_DATE.parse(amz_date));
		} catch (Exception ex) {
			throw new AuthException("AuthorizationHeaderMalformed", 400, "日付形式が不正です: " + amz_date);
		}
	}

	public static byte[] sha256(byte[] data) throws Exception {
		return MessageDigest.getInstance("SHA-256").digest(data);
	}

	private static byte[] hmac(byte[] key, String data) throws Exception {
		Mac mac = Mac.getInstance("HmacSHA256");
		mac.init(new SecretKeySpec(key, "HmacSHA256"));
		return mac.doFinal(data.getBytes(StandardCharsets.UTF_8));
	}

	public static String hex(byte[] data) {
		StringBuilder sb = new StringBuilder();
		for (byte b : data) {
			sb.append(String.format("%02x", b & 0xFF));
		}
		return sb.toString();
	}

	/**
     * aws-chunked（STREAMING-AWS4-HMAC-SHA256-PAYLOAD）のデコード。
     * チャンク署名自体の検証は行わず、初期署名の検証のみで受け付ける。
     */
	public static InputStream aws_chunked_stream(final InputStream in) {
		return new InputStream() {
			private byte[] buffer = new byte[0];
			private int pos = 0;
			private boolean finished = false;

			@Override
			public int read() throws IOException {
				byte[] one = new byte[1];
				int length = read(one, 0, 1);
				if (length < 0) return -1;
				return one[0] & 0xFF;
			}

			@Override
			public int read(byte[] out, int offset, int length) throws IOException {
				if (pos >= buffer.length) {
					if (finished) return -1;
					if (read_chunk() == false) return -1;
				}
				int copy = Math.min(length, buffer.length - pos);
				System.arraycopy(buffer, pos, out, offset, copy);
				pos += copy;
				return copy;
			}

			private boolean read_chunk() throws IOException {
				String header = read_line();
				if (header == null) {
					finished = true;
					return false;
				}
				int semicolon = header.indexOf(';');
				String size_text = header;
				if (semicolon >= 0) size_text = header.substring(0, semicolon);
				int size;
				try {
					size = Integer.parseInt(size_text.trim(), 16);
				} catch (NumberFormatException ex) {
					throw new IOException("aws-chunkedのチャンクサイズが不正です: " + header);
				}
				if (size == 0) {
					//トレーラーを読み捨てる
					String line;
					while ((line = read_line()) != null && line.equals("") == false) {
						//読み捨て
					}
					finished = true;
					return false;
				}
				buffer = in.readNBytes(size);
				pos = 0;
				//チャンク末尾のCRLF
				read_line();
				return buffer.length > 0;
			}

			private String read_line() throws IOException {
				ByteArrayOutputStream line = new ByteArrayOutputStream();
				int c;
				boolean any = false;
				while ((c = in.read()) != -1) {
					any = true;
					if (c == '\n') break;
					if (c != '\r') line.write(c);
				}
				if (any == false) return null;
				return line.toString(StandardCharsets.UTF_8);
			}
		};
	}
}
