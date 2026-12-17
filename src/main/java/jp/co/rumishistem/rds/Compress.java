package jp.co.rumishistem.rds;

import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Locale;

import com.github.luben.zstd.ZstdInputStream;
import com.github.luben.zstd.ZstdOutputStream;
import jp.co.rumishistem.rds.Type.CompressType;

/**
 * 実体ファイルの圧縮まわり。
 * 圧縮対象はテキスト系MimeType（zstd）、JPEG（JPEG XLへの非可逆再エンコード）、
 * JPEG以外の非可逆画像（WebP非可逆・HEIC。AVIFへの非可逆再エンコード）。
 * 可逆画像（PNG/APNG/GIF/WebP可逆等）と既にAVIFのものはそのままにする。
 * 実体の置き場所は、素が Data/<ID>、圧縮済みが Data/<ID>_CP で、
 * どちらを読むかはDATA_FILE.COMPRESS列で決まる（実体の形式）。
 * IS_COMPRESSED列は圧縮処理済みかどうか（小さくならず破棄した場合も含む）で、再試行防止用。
 * 圧縮は_CPへ書いて検証し、COMPRESS列の更新をcommitしてから素を消す順序にすることで、
 * 途中でクラッシュしても「DBの指す実体が必ず存在する」状態を保つ。
 *
 * JPEG XLは非可逆なので元JPEGへは戻らない。配信はJPEGへ再エンコードして返すため、
 * MIMETYPEはimage/jpegのまま、SIZE列は配信JPEGのサイズ、HASH/ETagは元アップロードの
 * BLAKE3のまま（重複排除の同一性とETagとして使う）にする。
 *
 * AVIFも同様に非可逆で元へは戻らない。配信は元の形式へ再エンコードして返すのが原則で、
 * WebPはWebPへ戻す。HEICは再エンコード手段が重く互換性も悪いため、配信はJPEGにし、
 * MIMETYPEもimage/jpegへ書き換える。SIZE列は配信形式のサイズ、HASH/ETagは元のまま。
 */
public class Compress {
	//zstdの圧縮レベル。ワーカースレッドで非同期にやるので高めにする
	public final static int ZSTD_LEVEL = 10;
	//cjxlのeffort（1〜10）。ワーカースレッドで非同期にやるので既定より少し高め
	public final static int JPEG_XL_EFFORT = 7;

	//外部コマンドが無いことを示す例外。圧縮を諦めて素保存にし、処理済みフラグは立てない
	//（コマンドを入れて再起動すれば遡及圧縮で拾われる）
	public static class ToolMissingException extends IOException {
		public ToolMissingException(String message) {
			super(message);
		}
	}

	/**
	 * テキスト系MimeTypeかどうか。判定器（MimeType）のテキスト系と整合させる
	 */
	public static boolean is_text_mimetype(String mimetype) {
		if (mimetype == null) return false;
		String value = mimetype.split(";")[0].trim().toLowerCase(Locale.ROOT);
		if (value.startsWith("text/")) return true;
		if (value.equals("application/json")) return true;
		if (value.equals("application/xml")) return true;
		if (value.equals("image/svg+xml")) return true;
		if (value.endsWith("+json")) return true;
		if (value.endsWith("+xml")) return true;
		return false;
	}

	/**
	 * JPEGかどうか
	 */
	public static boolean is_jpeg_mimetype(String mimetype) {
		if (mimetype == null) return false;
		return mimetype.split(";")[0].trim().toLowerCase(Locale.ROOT).equals("image/jpeg");
	}

	private static String base_mimetype(String mimetype) {
		if (mimetype == null) return "";
		return mimetype.split(";")[0].trim().toLowerCase(Locale.ROOT);
	}

	/**
	 * JPEG以外の非可逆画像（AVIF変換対象）かどうか。
	 * 既にAVIFのものは再変換しても劣化が増えるだけなので対象外。
	 * WebPの可逆・アニメーション・アルファ付きは中身を見ないと分からないので、
	 * ここでは候補として返し、compress_work側でwebp_is_lossy_stillで絞る。
	 */
	public static boolean is_avif_mimetype(String mimetype) {
		String value = base_mimetype(mimetype);
		return value.equals("image/webp") || value.equals("image/heic") || value.equals("image/heif");
	}

	/**
	 * AVIF実体の配信形式。WebPはWebPへ戻し、HEICはJPEGで配信する
	 */
	public static String avif_served_mimetype(String mimetype) {
		if (base_mimetype(mimetype).equals("image/webp")) return "image/webp";
		return "image/jpeg";
	}

	/**
	 * 圧縮対象なら実体の形式を、対象外ならnullを返す
	 */
	public static CompressType target_type(String mimetype) {
		if (is_text_mimetype(mimetype)) return CompressType.Zstd;
		if (is_jpeg_mimetype(mimetype)) return CompressType.JpegXl;
		if (is_avif_mimetype(mimetype)) return CompressType.Avif;
		return null;
	}

	/**
	 * 実体ファイルのパス。圧縮済みは_CP付き
	 */
	public static Path entity_path(long file_id, CompressType type) {
		if (type != CompressType.None) {
			return Config.Dir.Data.resolve(file_id + "_CP");
		}
		return Config.Dir.Data.resolve(String.valueOf(file_id));
	}

	/**
	 * 実体を読むストリーム。zstd圧縮済みなら解凍しながら返す。
	 * JPEG XL・AVIFはストリームで元の形式へ戻せないので、一時ファイルへ展開すること
	 */
	public static InputStream open_input(Path path, CompressType type) throws IOException {
		if (type == CompressType.JpegXl) {
			throw new IOException("JPEG XL実体はdecode_jpeg_xlで展開してください");
		}
		if (type == CompressType.Avif) {
			throw new IOException("AVIF実体はdecode_avifで展開してください");
		}
		InputStream in = new FileInputStream(path.toFile());
		if (type == CompressType.Zstd) {
			return new ZstdInputStream(in);
		}
		return in;
	}

	/**
	 * srcをzstd圧縮してdstへ書く。書き終わったらfsyncする。
	 * 圧縮後のサイズを返す（元より小さいかの判断は呼び出し側）
	 */
	public static long compress_file(Path src, Path dst) throws IOException {
		try (InputStream in = new FileInputStream(src.toFile());
			ZstdOutputStream out = new ZstdOutputStream(new FileOutputStream(dst.toFile()), ZSTD_LEVEL)) {
			byte[] buffer = new byte[65536];
			int rl;
			while ((rl = in.read(buffer)) != -1) {
				out.write(buffer, 0, rl);
			}
		}
		fsync(dst);
		return Files.size(dst);
	}

	/**
	 * JPEGを非可逆JPEG XLへ再エンコードしてdstへ書く。書き終わったらfsyncする。
	 * 圧縮後のサイズを返す。CMYK・12bit・壊れたJPEG等で変換できない場合はIOException。
	 * cjxlが無い場合はToolMissingException。
	 */
	public static long encode_jpeg_xl(Path src, Path dst) throws IOException {
		run_tool(new String[] {
			Config.Compress.Cjxl,
			src.toString(),
			dst.toString(),
			"--lossless_jpeg=0",
			"--distance=" + Config.Compress.JpegXlDistance,
			"--effort=" + JPEG_XL_EFFORT,
			"--quiet"
		});
		fsync(dst);
		return Files.size(dst);
	}

	/**
	 * JPEG XL実体をJPEGへ再エンコードしてdst（.jpgで終わるパス）へ書く。
	 * 書き出したJPEGのサイズを返す。djxlが無い場合はToolMissingException。
	 */
	public static long decode_jpeg_xl(Path src, Path dst) throws IOException {
		run_tool(new String[] {
			Config.Compress.Djxl,
			src.toString(),
			dst.toString(),
			"--jpeg_quality=" + Config.Compress.JpegQuality,
			"--quiet"
		});
		return Files.size(dst);
	}

	/**
	 * JPEG XL実体を配信可能なJPEGの一時ファイルへ展開する。呼び出し側が消すこと。
	 */
	public static Path decode_jpeg_xl_temp(Path src) throws IOException {
		Files.createDirectories(Config.Dir.Tmp);
		Path dst = Files.createTempFile(Config.Dir.Tmp, "jxl_", ".jpg");
		try {
			decode_jpeg_xl(src, dst);
			return dst;
		} catch (IOException ex) {
			Files.deleteIfExists(dst);
			throw ex;
		}
	}

	/**
	 * WebPが非可逆・静止画・アルファ無しかどうか。チャンクを辿って判定する。
	 * VP8L（可逆）、ANIM/ANMF（アニメーション）、ALPHやVP8Xのアルファフラグがあれば対象外。
	 * ffmpegのlibaomはアルファ付きAVIF（補助画像）を作れずアルファが落ちるため、
	 * アルファ付きは変換しないで素保存する。
	 */
	public static boolean webp_is_lossy_still(Path path) throws IOException {
		byte[] head = read_head(path, 1048576);
		if (head.length < 20) return false;
		if (ascii_equals(head, 0, "RIFF") == false || ascii_equals(head, 8, "WEBP") == false) return false;
		boolean lossy = false;
		int offset = 12;
		while (offset + 8 <= head.length) {
			String chunk = new String(head, offset, 4, java.nio.charset.StandardCharsets.US_ASCII);
			long chunk_size = little_endian_u32(head, offset + 4);
			if (chunk.equals("VP8 ")) lossy = true;
			if (chunk.equals("VP8L")) return false;
			if (chunk.equals("ANIM") || chunk.equals("ANMF")) return false;
			if (chunk.equals("ALPH")) return false;
			if (chunk.equals("VP8X") && offset + 8 < head.length) {
				int flags = head[offset + 8] & 0xFF;
				//0x02=アニメーション、0x10=アルファ
				if ((flags & 0x02) != 0 || (flags & 0x10) != 0) return false;
			}
			//チャンクは偶数バイト境界に揃う
			long next = offset + 8 + chunk_size + (chunk_size % 2);
			if (next <= offset || next > Integer.MAX_VALUE) break;
			offset = (int)next;
			//画像データ本体（VP8）まで来たら以降はメタデータだけなので打ち切る
			if (lossy) break;
		}
		return lossy;
	}

	/**
	 * HEICが静止画かどうか。シーケンス系ブランド（hevc/hevx/msf1/heis）は対象外。
	 */
	public static boolean heic_is_still(Path path) throws IOException {
		byte[] head = read_head(path, 64);
		if (head.length < 12 || ascii_equals(head, 4, "ftyp") == false) return false;
		String brand = new String(head, 8, 4, java.nio.charset.StandardCharsets.US_ASCII);
		if (brand.equals("hevc") || brand.equals("hevx") || brand.equals("msf1") || brand.equals("heis")) return false;
		return true;
	}

	/**
	 * 画像の寸法 {幅, 高さ}。取れなければnull。
	 * 変換前後で寸法が変わっていないかの検証と、画素数上限の判定に使う。
	 * HEICのグリッド画像はタイルごとのispeも混ざるので、面積が最大のものを採る
	 * （ffmpegがタイル1枚だけデコードした場合の検出にもなる）。
	 */
	public static int[] image_dimensions(Path path, String mimetype) throws IOException {
		String value = base_mimetype(mimetype);
		if (value.equals("image/webp")) return webp_dimensions(path);
		if (value.equals("image/jpeg")) return jpeg_dimensions(path);
		if (value.equals("image/heic") || value.equals("image/heif") || value.equals("image/avif")) return ispe_dimensions(path);
		return null;
	}

	private static int[] webp_dimensions(Path path) throws IOException {
		byte[] head = read_head(path, 64);
		if (head.length < 30) return null;
		if (ascii_equals(head, 0, "RIFF") == false || ascii_equals(head, 8, "WEBP") == false) return null;
		String chunk = new String(head, 12, 4, java.nio.charset.StandardCharsets.US_ASCII);
		if (chunk.equals("VP8X")) {
			//キャンバスサイズ-1が24bitリトルエンディアンで入っている
			int width = little_endian_u24(head, 24) + 1;
			int height = little_endian_u24(head, 27) + 1;
			return new int[] { width, height };
		}
		if (chunk.equals("VP8 ")) {
			//フレームタグ3バイト＋マジック3バイトの後に14bitずつ
			int width = little_endian_u16(head, 26) & 0x3FFF;
			int height = little_endian_u16(head, 28) & 0x3FFF;
			if (width == 0 || height == 0) return null;
			return new int[] { width, height };
		}
		if (chunk.equals("VP8L")) {
			//シグネチャ1バイトの後に幅-1・高さ-1が14bitずつ詰まっている
			long packed = little_endian_u32(head, 21);
			int width = (int)(packed & 0x3FFF) + 1;
			int height = (int)((packed >> 14) & 0x3FFF) + 1;
			return new int[] { width, height };
		}
		return null;
	}

	private static int[] jpeg_dimensions(Path path) throws IOException {
		byte[] head = read_head(path, 1048576);
		int offset = 2;
		while (offset + 9 < head.length) {
			if ((head[offset] & 0xFF) != 0xFF) return null;
			int marker = head[offset + 1] & 0xFF;
			//SOF0〜SOF15（DHT・JPG・DACを除く）に寸法が入っている
			if (marker >= 0xC0 && marker <= 0xCF && marker != 0xC4 && marker != 0xC8 && marker != 0xCC) {
				int height = big_endian_u16(head, offset + 5);
				int width = big_endian_u16(head, offset + 7);
				if (width == 0 || height == 0) return null;
				return new int[] { width, height };
			}
			int segment_size = big_endian_u16(head, offset + 2);
			if (segment_size < 2) return null;
			offset += 2 + segment_size;
		}
		return null;
	}

	private static int[] ispe_dimensions(Path path) throws IOException {
		//ispeボックスはメタデータ側にあるので、先頭数MBだけ探す
		byte[] head = read_head(path, 4194304);
		int[] best = null;
		long best_area = 0;
		for (int i = 0; i + 16 <= head.length; i++) {
			if (ascii_equals(head, i, "ispe") == false) continue;
			//タイプの後にバージョン・フラグ4バイト、幅・高さが32bitビッグエンディアン
			long width = big_endian_u32(head, i + 8);
			long height = big_endian_u32(head, i + 12);
			if (width == 0 || height == 0 || width > 100000 || height > 100000) continue;
			long area = width * height;
			if (area > best_area) {
				best_area = area;
				best = new int[] { (int)width, (int)height };
			}
		}
		return best;
	}

	private static byte[] read_head(Path path, int max_length) throws IOException {
		try (InputStream in = new FileInputStream(path.toFile())) {
			return in.readNBytes(max_length);
		}
	}

	private static boolean ascii_equals(byte[] data, int offset, String text) {
		if (offset + text.length() > data.length) return false;
		for (int i = 0; i < text.length(); i++) {
			if (data[offset + i] != (byte)text.charAt(i)) return false;
		}
		return true;
	}

	private static int little_endian_u16(byte[] data, int offset) {
		return (data[offset] & 0xFF) | ((data[offset + 1] & 0xFF) << 8);
	}

	private static int little_endian_u24(byte[] data, int offset) {
		return (data[offset] & 0xFF) | ((data[offset + 1] & 0xFF) << 8) | ((data[offset + 2] & 0xFF) << 16);
	}

	private static long little_endian_u32(byte[] data, int offset) {
		return (data[offset] & 0xFFL) | ((data[offset + 1] & 0xFFL) << 8)
			| ((data[offset + 2] & 0xFFL) << 16) | ((data[offset + 3] & 0xFFL) << 24);
	}

	private static int big_endian_u16(byte[] data, int offset) {
		return ((data[offset] & 0xFF) << 8) | (data[offset + 1] & 0xFF);
	}

	private static long big_endian_u32(byte[] data, int offset) {
		return ((data[offset] & 0xFFL) << 24) | ((data[offset + 1] & 0xFFL) << 16)
			| ((data[offset + 2] & 0xFFL) << 8) | (data[offset + 3] & 0xFFL);
	}

	/**
	 * WebP・HEICを非可逆AVIFへ再エンコードしてdstへ書く。書き終わったらfsyncする。
	 * 圧縮後のサイズを返す。変換できない場合はIOException、
	 * ffmpeg（またはlibaomエンコーダ）が無い場合はToolMissingException。
	 * HEICは10bitのまま、WebPは8bitでエンコードする。
	 */
	public static long encode_avif(Path src, Path dst, String mimetype) throws IOException {
		String pix_fmt = "yuv420p";
		if (base_mimetype(mimetype).equals("image/webp") == false) pix_fmt = "yuv420p10le";
		run_tool(new String[] {
			Config.Compress.Ffmpeg,
			"-v", "error",
			"-y",
			"-i", src.toString(),
			"-frames:v", "1",
			"-map_metadata", "-1",
			"-c:v", "libaom-av1",
			"-crf", String.valueOf(Config.Compress.AvifCrf),
			"-b:v", "0",
			"-cpu-used", "6",
			"-still-picture", "1",
			"-pix_fmt", pix_fmt,
			"-f", "avif",
			dst.toString()
		});
		fsync(dst);
		return Files.size(dst);
	}

	/**
	 * AVIF実体を配信形式（WebPまたはJPEG）へ再エンコードしてdstへ書く。
	 * 書き出したサイズを返す。ffmpeg（または必要なエンコーダ）が無い場合はToolMissingException。
	 */
	public static long decode_avif(Path src, Path dst, String served_mimetype) throws IOException {
		if (base_mimetype(served_mimetype).equals("image/webp")) {
			run_tool(new String[] {
				Config.Compress.Ffmpeg,
				"-v", "error",
				"-y",
				"-i", src.toString(),
				"-frames:v", "1",
				"-map_metadata", "-1",
				"-c:v", "libwebp",
				"-lossless", "0",
				"-quality", String.valueOf(Config.Compress.WebpQuality),
				"-f", "webp",
				dst.toString()
			});
		} else {
			//ffmpegのJPEG品質は-q:v（2が最高画質〜31）。品質85程度はq=3あたり
			int q = Math.max(2, Math.min(31, (100 - Config.Compress.JpegQuality) / 5 + 1));
			run_tool(new String[] {
				Config.Compress.Ffmpeg,
				"-v", "error",
				"-y",
				"-i", src.toString(),
				"-frames:v", "1",
				"-map_metadata", "-1",
				"-c:v", "mjpeg",
				"-q:v", String.valueOf(q),
				"-pix_fmt", "yuvj420p",
				"-f", "image2",
				dst.toString()
			});
		}
		return Files.size(dst);
	}

	/**
	 * AVIF実体を配信形式の一時ファイルへ展開する。呼び出し側が消すこと。
	 */
	public static Path decode_avif_temp(Path src, String served_mimetype) throws IOException {
		Files.createDirectories(Config.Dir.Tmp);
		String suffix = ".jpg";
		if (base_mimetype(served_mimetype).equals("image/webp")) suffix = ".webp";
		Path dst = Files.createTempFile(Config.Dir.Tmp, "avif_", suffix);
		try {
			decode_avif(src, dst, served_mimetype);
			return dst;
		} catch (IOException ex) {
			Files.deleteIfExists(dst);
			throw ex;
		}
	}

	//外部コマンドの上限時間。AVIFエンコードは重いが、ワーカーを無期限に塞がない
	private final static int TOOL_TIMEOUT_SEC = 600;

	private static void run_tool(String[] command) throws IOException {
		//出力は一時ファイルへ逃がす（パイプ詰まりとタイムアウト判定のため）
		Path log_path = Files.createTempFile("rds_tool_", ".log");
		try {
			Process process;
			try {
				process = new ProcessBuilder(command)
					.redirectErrorStream(true)
					.redirectOutput(log_path.toFile())
					.start();
			} catch (IOException ex) {
				throw new ToolMissingException("外部コマンドが実行できません: " + command[0] + " (" + ex.getMessage() + ")");
			}
			boolean finished;
			try {
				finished = process.waitFor(TOOL_TIMEOUT_SEC, java.util.concurrent.TimeUnit.SECONDS);
			} catch (InterruptedException ex) {
				Thread.currentThread().interrupt();
				process.destroyForcibly();
				throw new IOException("外部コマンドが中断されました: " + command[0]);
			}
			if (finished == false) {
				process.destroyForcibly();
				throw new IOException(command[0] + "が" + TOOL_TIMEOUT_SEC + "秒以内に終わらなかったので打ち切りました");
			}
			int exit_code = process.exitValue();
			if (exit_code != 0) {
				String output = Files.readString(log_path, java.nio.charset.StandardCharsets.UTF_8);
				String detail = output.trim();
				if (detail.length() > 500) detail = detail.substring(detail.length() - 500);
				//ffmpegに必要なエンコーダが入っていない場合はコマンド不足として扱う
				//（入れて再起動すれば遡及圧縮で拾われるよう、処理済みフラグを立てない）
				if (detail.contains("Unknown encoder")) {
					throw new ToolMissingException("外部コマンドに必要なエンコーダがありません: " + command[0] + " (" + detail + ")");
				}
				throw new IOException(command[0] + "が失敗しました（終了コード" + exit_code + "）: " + detail);
			}
		} finally {
			Files.deleteIfExists(log_path);
		}
	}

	private static void fsync(Path path) throws IOException {
		//電源断でも_CPが欠けないようfsyncする
		try (java.nio.channels.FileChannel channel = java.nio.channels.FileChannel.open(path, java.nio.file.StandardOpenOption.WRITE)) {
			channel.force(true);
		}
	}
}
