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
 * 圧縮対象はテキスト系MimeType（zstd）とJPEG（JPEG XLへの非可逆再エンコード）。
 * 実体の置き場所は、素が Data/<ID>、圧縮済みが Data/<ID>_CP で、
 * どちらを読むかはDATA_FILE.COMPRESS列で決まる（実体の形式）。
 * IS_COMPRESSED列は圧縮処理済みかどうか（小さくならず破棄した場合も含む）で、再試行防止用。
 * 圧縮は_CPへ書いて検証し、COMPRESS列の更新をcommitしてから素を消す順序にすることで、
 * 途中でクラッシュしても「DBの指す実体が必ず存在する」状態を保つ。
 *
 * JPEG XLは非可逆なので元JPEGへは戻らない。配信はJPEGへ再エンコードして返すため、
 * MIMETYPEはimage/jpegのまま、SIZE列は配信JPEGのサイズ、HASH/ETagは元アップロードの
 * BLAKE3のまま（重複排除の同一性とETagとして使う）にする。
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

	/**
	 * 圧縮対象なら実体の形式を、対象外ならnullを返す
	 */
	public static CompressType target_type(String mimetype) {
		if (is_text_mimetype(mimetype)) return CompressType.Zstd;
		if (is_jpeg_mimetype(mimetype)) return CompressType.JpegXl;
		return null;
	}

	/**
	 * 実体ファイルのパス。圧縮済みは_CP付き
	 */
	public static Path entity_path(long file_id, CompressType type) {
		if (type == CompressType.Zstd || type == CompressType.JpegXl) {
			return Config.Dir.Data.resolve(file_id + "_CP");
		}
		return Config.Dir.Data.resolve(String.valueOf(file_id));
	}

	/**
	 * 実体を読むストリーム。zstd圧縮済みなら解凍しながら返す。
	 * JPEG XLはストリームでJPEGへ戻せないので、decode_jpeg_xlで一時ファイルへ展開すること
	 */
	public static InputStream open_input(Path path, CompressType type) throws IOException {
		if (type == CompressType.JpegXl) {
			throw new IOException("JPEG XL実体はdecode_jpeg_xlで展開してください");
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

	private static void run_tool(String[] command) throws IOException {
		Process process;
		try {
			process = new ProcessBuilder(command)
				.redirectErrorStream(true)
				.start();
		} catch (IOException ex) {
			throw new ToolMissingException("外部コマンドが実行できません: " + command[0] + " (" + ex.getMessage() + ")");
		}
		String output;
		try (InputStream in = process.getInputStream()) {
			output = new String(in.readAllBytes(), java.nio.charset.StandardCharsets.UTF_8);
		}
		int exit_code;
		try {
			exit_code = process.waitFor();
		} catch (InterruptedException ex) {
			Thread.currentThread().interrupt();
			process.destroyForcibly();
			throw new IOException("外部コマンドが中断されました: " + command[0]);
		}
		if (exit_code != 0) {
			String detail = output.trim();
			if (detail.length() > 500) detail = detail.substring(detail.length() - 500);
			throw new IOException(command[0] + "が失敗しました（終了コード" + exit_code + "）: " + detail);
		}
	}

	private static void fsync(Path path) throws IOException {
		//電源断でも_CPが欠けないようfsyncする
		try (java.nio.channels.FileChannel channel = java.nio.channels.FileChannel.open(path, java.nio.file.StandardOpenOption.WRITE)) {
			channel.force(true);
		}
	}
}
