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
 * 圧縮対象はテキスト系MimeTypeだけ（るみ指定、2026-12-17）。
 * 実体の置き場所は、素が Data/<ID>、zstd圧縮済みが Data/<ID>_CP で、
 * どちらを読むかはDATA_FILE.COMPRESS列で決まる（実体の形式）。
 * IS_COMPRESSED列は圧縮処理済みかどうか（小さくならず破棄した場合も含む）で、再試行防止用。
 * 圧縮は_CPへ書いて検証し、COMPRESS列の更新をcommitしてから素を消す順序にすることで、
 * 途中でクラッシュしても「DBの指す実体が必ず存在する」状態を保つ。
 */
public class Compress {
	//zstdの圧縮レベル。ワーカースレッドで非同期にやるので高めにする
	public final static int ZSTD_LEVEL = 10;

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
	 * 実体ファイルのパス。圧縮済みは_CP付き
	 */
	public static Path entity_path(long file_id, CompressType type) {
		if (type == CompressType.Zstd) {
			return Config.Dir.Data.resolve(file_id + "_CP");
		}
		return Config.Dir.Data.resolve(String.valueOf(file_id));
	}

	/**
	 * 実体を読むストリーム。圧縮済みなら解凍しながら返す
	 */
	public static InputStream open_input(Path path, CompressType type) throws IOException {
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
		//電源断でも_CPが欠けないようfsyncする（ZstdOutputStreamが下位も閉じるので開き直す）
		try (java.nio.channels.FileChannel channel = java.nio.channels.FileChannel.open(dst, java.nio.file.StandardOpenOption.WRITE)) {
			channel.force(true);
		}
		return Files.size(dst);
	}
}
