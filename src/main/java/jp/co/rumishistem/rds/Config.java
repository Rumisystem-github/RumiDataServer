package jp.co.rumishistem.rds;

import java.io.BufferedReader;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;

public class Config {
	public static class Dir {
		public static Path Tmp;
		public static Path Data;
	}

	public static class SQL {
		public static String Host;
		public static int Port;
		public static String DB;
		public static String User;
		public static String Password;
	}

	public static class S3 {
		public static String Host = "0.0.0.0";
		public static int Port = 9000;
		public static String Domain = "";
	}

	public static class Get {
		public static String Host = "0.0.0.0";
		public static int Port = 9001;
		public static int MaxConnection = 128;
		public static int MaxConnectionPerIp = 16;
		public static int CacheMaxAge = 31536000;
		public static int MaxClientPerFile = 5;
		public static int BlockSize = 65536;
		public static int MaxQueuePerFile = 64;
		public static int QueueTimeoutSec = 30;
		//1ブロック送信にこれ以上かかるクライアントは番を譲る（遅い相手に全体を止めさせない）
		public static int TurnTimeoutSec = 5;
		//NGINX等のリバースプロキシ経由でForwardedヘッダーのクライアントIPを信用するか
		public static boolean TrustForwarded = false;
		//Forwardedを信用する接続元プロキシのIP（カンマ区切り）。既定はループバックのみ
		public static String TrustedProxy = "127.0.0.1,::1";
	}

	public static class Compress {
		//JPEG→JPEG XL変換に使う外部コマンド（libjxl-tools）。PATHに無い場合は絶対パスを書く
		public static String Cjxl = "cjxl";
		public static String Djxl = "djxl";
		//cjxlのdistance（JND単位、0が無劣化、大きいほど小さい）。Config.iniでは文字列で書く
		public static String JpegXlDistance = "2.0";
		//配信時にJPEGへ再エンコードする際の品質
		public static int JpegQuality = 85;
		//WebP・HEIC→AVIF変換と配信時の再エンコードに使う外部コマンド（ffmpeg、libaom・libwebp入り）
		public static String Ffmpeg = "ffmpeg";
		//libaom-av1のCRF（0〜63、大きいほど小さい）
		public static int AvifCrf = 32;
		//配信時にWebPへ再エンコードする際の品質
		public static int WebpQuality = 85;
		//これより画素数が多い画像はAVIF変換しない（エンコードが重くワーカーを塞ぐため）。
		//上限を上げて再起動すれば遡及圧縮で拾われるよう、処理済みフラグは立てない
		public static int AvifMaxPixels = 50000000;
		//圧縮専用スレッド数。処理・削除キューとは別スレッドで回す（AVIF可逆は1枚数秒かかり、
		//同じスレッドだとその間アップロード処理と削除が止まるため）。libaom自体も並列に使うので増やしすぎ注意
		public static int Threads = 2;
		//配信時にJPEG XL・AVIF実体を元の形式へ展開した結果を置くキャッシュの上限（MB）。
		//展開は外部コマンドで重いため、同じ実体へのアクセスが集中しても1回で済ませる
		public static int DecodeCacheMaxMb = 1024;
		//配信展開キャッシュの保持時間（時間）。最終アクセスからこれを過ぎたものは
		//定期掃除で消す（るみ指定2026-12-17、既定24時間＝1日）。0以下で期限切れ削除なし
		public static int DecodeCacheTtlHours = 24;
	}

	public static class Rdscp {
		//RNTP（UDP）で待ち受けるポート
		public static int Port = 9502;
	}

	public static class Redis {
		public static String Host;
		public static int Port;
		public static String Password;
		public static int DB;
	}

	public static void load() throws IOException {
		HashMap<String, Object> config = new HashMap<>();

		Path path = Path.of("./Config.ini");
		BufferedReader br = Files.newBufferedReader(path);

		try {
			String field = null;
			String line;
			while ((line = br.readLine()) != null) {
				if (line.equals("")) continue;
				if (line.startsWith("#") || line.startsWith(";")) continue;

				if (line.startsWith("[") && line.endsWith("]")) {
					field = line.substring(1, line.length() - 1);
				} else {
					int index = line.indexOf('=');
					if (index < 0) continue;
					String key = field + "." + line.substring(0, index);
					String value = line.substring(index + 1);

					if (value.length() >= 2 && value.startsWith("\"") && value.endsWith("\"")) {
						config.put(key, value.substring(1, value.length() - 1));
					} else if (value.equals("true") || value.equals("false")) {
						config.put(key, value.equals("true"));
					} else {
						config.put(key, Integer.parseInt(value));
					}
				}
			}
		} finally {
			br.close();
		}

		Dir.Tmp = Path.of((String)config.get("DIR.TMP"));
		Dir.Data = Path.of((String)config.get("DIR.DATA"));

		SQL.Host = (String)config.get("SQL.HOST");
		SQL.Port = (int)config.get("SQL.PORT");
		SQL.DB = (String)config.get("SQL.DB");
		SQL.User = (String)config.get("SQL.USER");
		SQL.Password = (String)config.get("SQL.PASS");

		//S3は任意設定。無ければ既定値（0.0.0.0:9000、path-styleのみ）
		if (config.get("S3.HOST") != null) S3.Host = (String)config.get("S3.HOST");
		if (config.get("S3.PORT") != null) S3.Port = (int)config.get("S3.PORT");
		if (config.get("S3.DOMAIN") != null) S3.Domain = (String)config.get("S3.DOMAIN");

		//公開配信は任意設定。無ければ既定値（0.0.0.0:9001）
		if (config.get("GET.HOST") != null) Get.Host = (String)config.get("GET.HOST");
		if (config.get("GET.PORT") != null) Get.Port = (int)config.get("GET.PORT");
		if (config.get("GET.MAX_CONNECTION") != null) Get.MaxConnection = (int)config.get("GET.MAX_CONNECTION");
		if (config.get("GET.MAX_CONNECTION_PER_IP") != null) Get.MaxConnectionPerIp = (int)config.get("GET.MAX_CONNECTION_PER_IP");
		if (config.get("GET.CACHE_MAX_AGE") != null) Get.CacheMaxAge = (int)config.get("GET.CACHE_MAX_AGE");
		if (config.get("GET.MAX_CLIENT_PER_FILE") != null) Get.MaxClientPerFile = (int)config.get("GET.MAX_CLIENT_PER_FILE");
		if (config.get("GET.BLOCK_SIZE") != null) Get.BlockSize = (int)config.get("GET.BLOCK_SIZE");
		if (config.get("GET.MAX_QUEUE_PER_FILE") != null) Get.MaxQueuePerFile = (int)config.get("GET.MAX_QUEUE_PER_FILE");
		if (config.get("GET.QUEUE_TIMEOUT_SEC") != null) Get.QueueTimeoutSec = (int)config.get("GET.QUEUE_TIMEOUT_SEC");
		if (config.get("GET.TURN_TIMEOUT_SEC") != null) Get.TurnTimeoutSec = (int)config.get("GET.TURN_TIMEOUT_SEC");
		if (config.get("GET.TRUST_FORWARDED") != null) Get.TrustForwarded = (boolean)config.get("GET.TRUST_FORWARDED");
		if (config.get("GET.TRUSTED_PROXY") != null) Get.TrustedProxy = (String)config.get("GET.TRUSTED_PROXY");

		//圧縮は任意設定。無ければ既定値（cjxl/djxlをPATHから探す）
		if (config.get("COMPRESS.CJXL") != null) Compress.Cjxl = (String)config.get("COMPRESS.CJXL");
		if (config.get("COMPRESS.DJXL") != null) Compress.Djxl = (String)config.get("COMPRESS.DJXL");
		if (config.get("COMPRESS.JPEG_XL_DISTANCE") != null) Compress.JpegXlDistance = (String)config.get("COMPRESS.JPEG_XL_DISTANCE");
		if (config.get("COMPRESS.JPEG_QUALITY") != null) Compress.JpegQuality = (int)config.get("COMPRESS.JPEG_QUALITY");
		if (config.get("COMPRESS.FFMPEG") != null) Compress.Ffmpeg = (String)config.get("COMPRESS.FFMPEG");
		if (config.get("COMPRESS.AVIF_CRF") != null) Compress.AvifCrf = (int)config.get("COMPRESS.AVIF_CRF");
		if (config.get("COMPRESS.WEBP_QUALITY") != null) Compress.WebpQuality = (int)config.get("COMPRESS.WEBP_QUALITY");
		if (config.get("COMPRESS.AVIF_MAX_PIXELS") != null) Compress.AvifMaxPixels = (int)config.get("COMPRESS.AVIF_MAX_PIXELS");
		if (config.get("COMPRESS.THREADS") != null) Compress.Threads = (int)config.get("COMPRESS.THREADS");
		if (config.get("COMPRESS.DECODE_CACHE_MAX_MB") != null) Compress.DecodeCacheMaxMb = (int)config.get("COMPRESS.DECODE_CACHE_MAX_MB");
		if (config.get("COMPRESS.DECODE_CACHE_TTL_HOURS") != null) Compress.DecodeCacheTtlHours = (int)config.get("COMPRESS.DECODE_CACHE_TTL_HOURS");

		//RDSCPは任意設定。無ければ既定値（UDP 9502）
		if (config.get("RDSCP.PORT") != null) Rdscp.Port = (int)config.get("RDSCP.PORT");

		Redis.Host = (String)config.get("REDIS.HOST");
		Redis.Port = (int)config.get("REDIS.PORT");
		Redis.Password = (String)config.get("REDIS.PASS");
		Redis.DB = (int)config.get("REDIS.DB");
	}
}