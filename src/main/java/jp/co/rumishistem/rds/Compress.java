package jp.co.rumishistem.rds;

import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.FileTime;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Locale;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantLock;

import com.github.luben.zstd.ZstdInputStream;
import com.github.luben.zstd.ZstdOutputStream;
import jp.co.rumishistem.rds.Type.CompressType;

/**
 * 実体ファイルの圧縮まわり。
 * 圧縮対象はテキスト系MimeType（zstd）、JPEG（JPEG XLへの非可逆再エンコード）、
 * JPEG以外の非可逆画像（WebP非可逆・HEIC。AVIFへの非可逆再エンコード）、
 * 可逆画像（PNG・WebP可逆・BMP。AVIF可逆モード）。
 * アニメーション（APNG/GIF/WebPアニメ）と既にAVIFのものはそのままにする。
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
 *
 * 可逆画像のAVIF可逆モード（libaomのCRF 0が可逆。-losslessだけでは効かないことを実測済み）は
 * ピクセルが完全に戻る。ffmpegのlibaomはアルファ付きAVIF（補助画像）を作れないため、
 * アルファは2つ目のグレースケールストリームに分けて入れ、配信時にalphamergeで戻す
 * （実体は内部形式なので、標準のAVIFアルファでなくてもよい）。
 * 確定前に「元」と「配信形式へ戻したもの」をRGBAへデコードしてハッシュ比較し、
 * 完全一致しなければ破棄する。比較は8bit RGBAで行うため、16bit等の深いビット深度の
 * PNGは対象外にする（切り捨てを可逆と誤認しないため）。
 * SIZE列は配信形式のサイズ、MIMETYPEは元のまま、HASH/ETagは元のまま。
 */
public class Compress {
	//zstdの圧縮レベル。ワーカースレッドで非同期にやるので高めにする
	public final static int ZSTD_LEVEL = 10;
	//cjxlのeffort（1〜10）。ワーカースレッドで非同期にやるので既定より少し高め
	public final static int JPEG_XL_EFFORT = 7;
	//配信展開キャッシュの排他用ロック（キーで振り分ける縞ロック。同じ実体への
	//同時アクセスで展開を1回に絞るためのもので、衝突しても少し待つだけ。
	//掃除側はtryLockで、ヒット・展開処理中の実体を消さないためにも使う）
	private final static ReentrantLock[] decode_lock_list = new ReentrantLock[64];
	//配信展開キャッシュの定期掃除スレッドを起動済みかどうか
	private final static AtomicBoolean decode_cache_sweeper_started = new AtomicBoolean(false);
	static {
		for (int i = 0; i < decode_lock_list.length; i++) decode_lock_list[i] = new ReentrantLock();
	}

	private static ReentrantLock decode_lock(String key) {
		return decode_lock_list[Math.floorMod(key.hashCode(), decode_lock_list.length)];
	}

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
	 * 可逆画像（AVIF可逆モードの対象）かどうか。
	 * APNGはimage/apngで別判定になるのでここには入らない。
	 * GIFはアニメーションの判定と配信時のパレット再生成でピクセル一致が保証しにくいため対象外。
	 * WebPは可逆・非可逆が中身を見ないと分からないので、ここでは候補として返し、
	 * compress_work側でwebp_is_lossless_stillで絞る（非可逆ならAvif側へ回る）。
	 */
	public static boolean is_lossless_avif_mimetype(String mimetype) {
		String value = base_mimetype(mimetype);
		return value.equals("image/png") || value.equals("image/bmp") || value.equals("image/webp");
	}

	/**
	 * 圧縮対象なら実体の形式を、対象外ならnullを返す。
	 * WebPは候補としてAvifを返し、実際に可逆AVIFへ回すかはcompress_work側で
	 * 中身（可逆・非可逆）を見て決める。
	 */
	public static CompressType target_type(String mimetype) {
		if (is_text_mimetype(mimetype)) return CompressType.Zstd;
		if (is_jpeg_mimetype(mimetype)) return CompressType.JpegXl;
		if (is_avif_mimetype(mimetype)) return CompressType.Avif;
		if (is_lossless_avif_mimetype(mimetype)) return CompressType.AvifLossless;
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
		if (type == CompressType.AvifLossless) {
			throw new IOException("AVIF可逆実体はdecode_avif_losslessで展開してください");
		}
		InputStream in = new FileInputStream(path.toFile());
		if (type == CompressType.Zstd) {
			return new ZstdInputStream(in);
		}
		return in;
	}

	//配信展開キャッシュの置き場所。Dir.Tmp配下
	public static Path decode_cache_dir() {
		return Config.Dir.Tmp.resolve("decode_cache");
	}

	//起動時にキャッシュ置き場を作っておく（圧縮画像の配信が来る前でも
	//置き場所を目視確認できるようにするため）。定期掃除もここで始める
	public static void init_decode_cache() throws IOException {
		Files.createDirectories(decode_cache_dir());
		start_decode_cache_sweeper();
	}

	/**
	 * JPEG XL・AVIF実体を配信形式へ展開したファイルを返す。展開は外部コマンドで重く、
	 * 同じ実体へアクセスが集中するとローテーション制限の手前で展開が並列に走って
	 * CPUとディスクを食い潰すため、結果をTmp/decode_cacheへ置いて使い回す。
	 * 同じ実体への同時アクセスは縞ロックで直列化し、展開は1回だけにする。
	 * 呼び出し側は返ったファイルを消さないこと（上限超過時に古い順で消えるほか、
	 * 最終アクセスからTTL（既定24時間）を過ぎたものは定期掃除で消える。
	 * 開く前に消えた場合はFileNotFoundExceptionになるので、呼び出し側の再試行で拾う）。
	 * キーには実体のサイズと更新時刻、再エンコード品質を含める（実体の差し替えや
	 * 品質設定の変更で古い展開結果を返さないため）。
	 * 最終アクセス時刻はキャッシュ実体の更新時刻で持ち、ヒットのたびに更新する
	 */
	public static Path decode_cached(Path src, CompressType type, String served_mimetype) throws IOException {
		String suffix = ".jpg";
		String quality = String.valueOf(Config.Compress.JpegQuality);
		if (type == CompressType.Avif && base_mimetype(served_mimetype).equals("image/webp")) {
			suffix = ".webp";
			quality = String.valueOf(Config.Compress.WebpQuality);
		}
		if (type == CompressType.AvifLossless) {
			quality = "lossless";
			suffix = ".png";
			if (base_mimetype(served_mimetype).equals("image/webp")) suffix = ".webp";
			if (base_mimetype(served_mimetype).equals("image/bmp")) suffix = ".bmp";
		}
		String key = src.getFileName() + "_" + type + "_" + quality + "_"
			+ Files.size(src) + "_" + Files.getLastModifiedTime(src).toMillis() + suffix;
		Path cache_dir = decode_cache_dir();
		Path cached = cache_dir.resolve(key);
		start_decode_cache_sweeper();
		ReentrantLock lock = decode_lock(key);
		lock.lock();
		try {
			if (Files.exists(cached)) {
				//最終アクセス時刻を更新する（TTL掃除と古い順の追い出しの基準）
				try {
					Files.setLastModifiedTime(cached, FileTime.fromMillis(System.currentTimeMillis()));
				} catch (IOException ex) {
					//時刻更新の失敗は配信を止める理由にならない
				}
				//掃除と競合して消えていたら下の展開へ回る
				if (Files.exists(cached)) return cached;
			}
			Files.createDirectories(cache_dir);
			Path temp = Files.createTempFile(cache_dir, "decode_", suffix);
			try {
				if (type == CompressType.JpegXl) {
					decode_jpeg_xl(src, temp);
				} else if (type == CompressType.Avif) {
					decode_avif(src, temp, served_mimetype);
				} else if (type == CompressType.AvifLossless) {
					decode_avif_lossless(src, temp, served_mimetype);
				} else {
					throw new IOException("展開キャッシュの対象外の形式です: " + type);
				}
				try {
					Files.move(temp, cached, StandardCopyOption.ATOMIC_MOVE);
				} catch (AtomicMoveNotSupportedException ex) {
					Files.move(temp, cached, StandardCopyOption.REPLACE_EXISTING);
				}
			} catch (IOException ex) {
				Files.deleteIfExists(temp);
				throw ex;
			}
			evict_decode_cache(cache_dir, cached);
			return cached;
		} finally {
			lock.unlock();
		}
	}

	//最終アクセスからTTL（既定24時間）を過ぎた展開キャッシュを定期的に消す。
	//アクセスが無い期間も掃除できるよう、起動時（init_decode_cache）か最初の配信展開時に
	//デーモンスレッドを1本立て、
	//起動直後にも1回掃除する（再起動前に溜まった期限切れを残さないため）
	private static void start_decode_cache_sweeper() {
		if (decode_cache_sweeper_started.compareAndSet(false, true) == false) return;
		Thread thread = new Thread(new Runnable() {
			@Override
			public void run() {
				while (true) {
					evict_decode_cache(decode_cache_dir(), null);
					try {
						Thread.sleep(3600_000L);
					} catch (InterruptedException ex) {
						return;
					}
				}
			}
		});
		thread.setDaemon(true);
		thread.setName("decode-cache-sweeper");
		thread.start();
	}

	private static long last_modified(Path path) {
		try {
			return Files.getLastModifiedTime(path).toMillis();
		} catch (IOException ex) {
			return 0;
		}
	}

	//展開キャッシュの掃除。最終アクセス（更新時刻）からTTL（既定24時間）を過ぎたものは
	//容量に関わらず消し、さらに上限を超えていたら古い順に消して上限内へ戻す。
	//keep（今入れたもの）は消さない。消去に失敗しても配信は止めない。
	//配信中の実体は最終アクセスが新しいのでTTLでは消えず、仮に開いた後で消えても
	//開いたまま読み続けられる。ヒット・展開処理中の実体は縞ロックが取れなければ飛ばし、
	//次回掃除で拾う
	private static void evict_decode_cache(Path cache_dir, Path keep) {
		try {
			if (Files.isDirectory(cache_dir) == false) return;
			long max = (long)Config.Compress.DecodeCacheMaxMb * 1024 * 1024;
			//TTLが0以下なら期限切れ削除はしない
			long expire_before = Long.MIN_VALUE;
			if (Config.Compress.DecodeCacheTtlHours > 0) {
				expire_before = System.currentTimeMillis() - (long)Config.Compress.DecodeCacheTtlHours * 3600_000L;
			}
			ArrayList<Path> file_list = new ArrayList<>();
			long total = 0;
			try (java.util.stream.Stream<Path> stream = Files.list(cache_dir)) {
				for (Path path : (Iterable<Path>)stream::iterator) {
					if (Files.isRegularFile(path) == false) continue;
					//展開途中のtmpは容量に数えない（名前がdecode_で始まる）。
					//ただしTTLを過ぎたものはクラッシュ残骸として消す
					if (path.getFileName().toString().startsWith("decode_")) {
						if (last_modified(path) < expire_before) Files.deleteIfExists(path);
						continue;
					}
					file_list.add(path);
					total += Files.size(path);
				}
			}
			file_list.sort(Comparator.comparingLong(Compress::last_modified));
			for (Path path : file_list) {
				boolean expired = last_modified(path) < expire_before;
				//古い順なので、期限内で容量も収まっていれば以降も消すものはない
				if (expired == false && total <= max) break;
				if (path.equals(keep)) continue;
				ReentrantLock lock = decode_lock(path.getFileName().toString());
				if (lock.tryLock() == false) continue;
				try {
					//判定後にアクセスされて最終アクセス時刻が更新されていたら消さない
					if (expired && last_modified(path) >= expire_before) continue;
					long size = Files.size(path);
					if (Files.deleteIfExists(path)) total -= size;
				} finally {
					lock.unlock();
				}
			}
		} catch (IOException ex) {
			//キャッシュの掃除失敗で配信を止めない
		}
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
	 * WebPが可逆・静止画かどうか。VP8Lチャンクがあり、アニメーションでなければ可逆。
	 * アルファ付きでもよい（アルファは別ストリームで可逆に運べるため）。
	 */
	public static boolean webp_is_lossless_still(Path path) throws IOException {
		byte[] head = read_head(path, 1048576);
		if (head.length < 20) return false;
		if (ascii_equals(head, 0, "RIFF") == false || ascii_equals(head, 8, "WEBP") == false) return false;
		boolean lossless = false;
		int offset = 12;
		while (offset + 8 <= head.length) {
			String chunk = new String(head, offset, 4, java.nio.charset.StandardCharsets.US_ASCII);
			long chunk_size = little_endian_u32(head, offset + 4);
			if (chunk.equals("VP8L")) lossless = true;
			if (chunk.equals("VP8 ")) return false;
			if (chunk.equals("ANIM") || chunk.equals("ANMF")) return false;
			if (chunk.equals("VP8X") && offset + 8 < head.length) {
				int flags = head[offset + 8] & 0xFF;
				//0x02=アニメーション
				if ((flags & 0x02) != 0) return false;
			}
			long next = offset + 8 + chunk_size + (chunk_size % 2);
			if (next <= offset || next > Integer.MAX_VALUE) break;
			offset = (int)next;
			if (lossless) break;
		}
		return lossless;
	}

	/**
	 * PNGのビット深度。取れなければ-1。
	 * 16bit等は8bit RGBA比較では切り捨てを検出できないため対象外にする。
	 * APNG（acTLチャンクがIDATより前）も-1を返して対象外にする。
	 */
	public static int png_bit_depth(Path path) throws IOException {
		byte[] head = read_head(path, 1048576);
		if (head.length < 26) return -1;
		int[] signature = { 0x89, 'P', 'N', 'G', 0x0D, 0x0A, 0x1A, 0x0A };
		for (int i = 0; i < signature.length; i++) {
			if ((head[i] & 0xFF) != signature[i]) return -1;
		}
		//IHDRは先頭チャンク。幅・高さの後にビット深度・カラータイプ
		if (ascii_equals(head, 12, "IHDR") == false) return -1;
		for (int i = 0; i + 4 <= head.length; i++) {
			if (ascii_equals(head, i, "acTL")) return -1;
			if (ascii_equals(head, i, "IDAT")) break;
		}
		return head[24] & 0xFF;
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
		if (value.equals("image/png") || value.equals("image/apng")) return png_dimensions(path);
		if (value.equals("image/bmp")) return bmp_dimensions(path);
		if (value.equals("image/heic") || value.equals("image/heif") || value.equals("image/avif")) return ispe_dimensions(path);
		return null;
	}

	private static int[] png_dimensions(Path path) throws IOException {
		byte[] head = read_head(path, 32);
		if (head.length < 24 || ascii_equals(head, 12, "IHDR") == false) return null;
		long width = big_endian_u32(head, 16);
		long height = big_endian_u32(head, 20);
		if (width == 0 || height == 0 || width > 100000 || height > 100000) return null;
		return new int[] { (int)width, (int)height };
	}

	private static int[] bmp_dimensions(Path path) throws IOException {
		byte[] head = read_head(path, 32);
		if (head.length < 26 || ascii_equals(head, 0, "BM") == false) return null;
		//DIBヘッダー（BITMAPINFOHEADER以降）は幅・高さが32bitリトルエンディアン（高さは負もありうる）
		int width = (int)little_endian_u32(head, 18);
		int height = (int)little_endian_u32(head, 22);
		if (height < 0) height = -height;
		if (width <= 0 || height == 0 || width > 100000 || height > 100000) return null;
		return new int[] { width, height };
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

	/**
	 * 可逆画像をAVIF可逆モードで圧縮してdstへ書く。書き終わったらfsyncする。
	 * 圧縮後のサイズを返す。変換できない場合はIOException、
	 * ffmpeg（またはlibaomエンコーダ）が無い場合はToolMissingException。
	 * libaomの可逆はCRF 0（-losslessだけでは効かず非可逆になることを実測済み）。
	 * アルファは2つ目のグレースケールストリームに分ける（ffmpegのlibaomは
	 * アルファ付きAVIFを作れないため）。アルファが無い画像でも同じ形にし、
	 * 配信側は常にalphamergeで戻す。
	 */
	public static long encode_avif_lossless(Path src, Path dst) throws IOException {
		run_tool(new String[] {
			Config.Compress.Ffmpeg,
			"-v", "error",
			"-y",
			"-i", src.toString(),
			"-filter_complex", "[0:v]format=rgba,split=2[color][alpha];[alpha]alphaextract[alpha]",
			"-map", "[color]",
			"-map", "[alpha]",
			"-frames:v", "1",
			"-map_metadata", "-1",
			"-c:v", "libaom-av1",
			"-crf", "0",
			"-b:v", "0",
			"-cpu-used", "6",
			"-still-picture", "1",
			"-f", "avif",
			dst.toString()
		});
		fsync(dst);
		return Files.size(dst);
	}

	/**
	 * AVIF可逆実体を元の形式（PNG・WebP可逆・BMP）へ戻してdstへ書く。
	 * 書き出したサイズを返す。ffmpegが無い場合はToolMissingException。
	 */
	public static long decode_avif_lossless(Path src, Path dst, String served_mimetype) throws IOException {
		String value = base_mimetype(served_mimetype);
		String[] codec;
		if (value.equals("image/webp")) {
			codec = new String[] { "-c:v", "libwebp", "-lossless", "1", "-f", "webp" };
		} else if (value.equals("image/bmp")) {
			codec = new String[] { "-c:v", "bmp", "-f", "image2" };
		} else {
			codec = new String[] { "-c:v", "png", "-f", "image2" };
		}
		String[] command = new String[13 + codec.length];
		command[0] = Config.Compress.Ffmpeg;
		command[1] = "-v";
		command[2] = "error";
		command[3] = "-y";
		command[4] = "-i";
		command[5] = src.toString();
		command[6] = "-filter_complex";
		command[7] = "[0:v:0][0:v:1]alphamerge";
		command[8] = "-frames:v";
		command[9] = "1";
		command[10] = "-map_metadata";
		command[11] = "-1";
		System.arraycopy(codec, 0, command, 12, codec.length);
		command[12 + codec.length] = dst.toString();
		run_tool(command);
		return Files.size(dst);
	}

	/**
	 * AVIF可逆実体を元の形式の一時ファイルへ展開する。呼び出し側が消すこと。
	 */
	public static Path decode_avif_lossless_temp(Path src, String served_mimetype) throws IOException {
		Files.createDirectories(Config.Dir.Tmp);
		String suffix = ".png";
		String value = base_mimetype(served_mimetype);
		if (value.equals("image/webp")) suffix = ".webp";
		if (value.equals("image/bmp")) suffix = ".bmp";
		Path dst = Files.createTempFile(Config.Dir.Tmp, "avif_ll_", suffix);
		try {
			decode_avif_lossless(src, dst, served_mimetype);
			return dst;
		} catch (IOException ex) {
			Files.deleteIfExists(dst);
			throw ex;
		}
	}

	/**
	 * 画像を8bit RGBAへデコードしたバイト列のSHA-256（hex）とバイト数。
	 * 可逆圧縮の検証用。「元」と「配信形式へ戻したもの」で一致すればピクセル完全一致。
	 * バイト数は寸法（幅×高さ×4）の確認にもなる。
	 * ffmpegが無い場合はToolMissingException、デコードできない場合はIOException。
	 */
	public static String[] pixel_hash(Path path) throws IOException {
		String[] command = {
			Config.Compress.Ffmpeg,
			"-v", "error",
			"-i", path.toString(),
			"-frames:v", "1",
			"-f", "rawvideo",
			"-pix_fmt", "rgba",
			"-"
		};
		Process process;
		try {
			process = new ProcessBuilder(command)
				.redirectError(ProcessBuilder.Redirect.DISCARD)
				.start();
		} catch (IOException ex) {
			throw new ToolMissingException("外部コマンドが実行できません: " + command[0] + " (" + ex.getMessage() + ")");
		}
		java.security.MessageDigest digest;
		try {
			digest = java.security.MessageDigest.getInstance("SHA-256");
		} catch (java.security.NoSuchAlgorithmException ex) {
			throw new IOException(ex);
		}
		long total = 0;
		try (InputStream in = process.getInputStream()) {
			byte[] buffer = new byte[65536];
			int rl;
			while ((rl = in.read(buffer)) != -1) {
				digest.update(buffer, 0, rl);
				total += rl;
			}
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
		if (process.exitValue() != 0 || total == 0) {
			throw new IOException("ピクセル取得に失敗しました: " + path);
		}
		return new String[] { java.util.HexFormat.of().formatHex(digest.digest()), String.valueOf(total) };
	}

	//外部コマンドの上限時間。AVIFエンコードは重いが、ワーカーを無期限に塞がない
	private final static int TOOL_TIMEOUT_SEC = 600;

	private static void run_tool(String[] command) throws IOException {
		//出力は一時ファイルへ逃がす（パイプ詰まりとタイムアウト判定のため）。
		//置き場所はシステムの/tmpではなくDir.Tmp配下に揃える
		Files.createDirectories(Config.Dir.Tmp);
		Path log_path = Files.createTempFile(Config.Dir.Tmp, "rds_tool_", ".log");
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
