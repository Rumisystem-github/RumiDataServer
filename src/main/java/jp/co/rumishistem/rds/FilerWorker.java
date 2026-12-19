package jp.co.rumishistem.rds;

import java.io.FileInputStream;
import java.nio.file.*;
import java.sql.SQLException;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import org.bouncycastle.crypto.digests.Blake3Digest;
import jp.co.rumishistem.libjrumiserver.SnowFlake;
import jp.co.rumishistem.rds.Type.CompressType;
import su.rumishistem.rumi_java_logger.SeverityLevel;
import su.rumishistem.rumi_java_sql.*;

public class FilerWorker {
	private static LinkedBlockingQueue<Long> process_queue = new LinkedBlockingQueue<>();
	private static LinkedBlockingQueue<Long> delete_queue = new LinkedBlockingQueue<>();
	private static LinkedBlockingQueue<Long> compress_queue = new LinkedBlockingQueue<>();
	//圧縮中のファイルID。同じ実体への重複投入（重複排除で同じファイルに複数リンクが付いた場合等）を
	//複数スレッドで同時に触らないための番。処理中のものは先行スレッドが最後までやるので重複分は捨ててよい
	private static Set<Long> compress_in_progress = ConcurrentHashMap.newKeySet();

	/**
	 * ファイラーのワーカーを起動します
	 * スレッドで起動してくれ。
	 */
	public static void start() {
		init();
		//圧縮は専用スレッドで回す。AVIF可逆等は1枚数秒かかるので、
		//処理・削除キューと同じスレッドだとその間アップロード処理と削除が止まってしまう
		int compress_threads = Math.max(1, Config.Compress.Threads);
		for (int i = 0; i < compress_threads; i++) {
			Thread thread = new Thread(new Runnable() {
				@Override
				public void run() {
					compress_loop();
				}
			});
			thread.setName("rds-compress-" + i);
			thread.start();
		}
		Main.logger.print(SeverityLevel.Informational, "[ FILER ] 圧縮スレッドを" + compress_threads + "本起動しました");
		work();
	}

	/**
	 * 圧縮専用スレッドのループ
	 */
	private static void compress_loop() {
		try {
			while (true) {
				Long file_id = compress_queue.take();
				if (compress_in_progress.add(file_id) == false) continue;
				try {
					compress_work(file_id);
				} finally {
					compress_in_progress.remove(file_id);
				}
			}
		} catch (InterruptedException ex) {
			return;
		}
	}

	/**
	 * 処理するキューを追加します
	 */
	public static void add_process_queue(long link_id) throws InterruptedException {
		process_queue.put(link_id);
	}

	/**
	 * 削除キューを追加します
	 */
	public static void add_delete_queue(long link_id) throws InterruptedException {
		delete_queue.put(link_id);
	}

	/**
	 * 圧縮キューを追加します（ファイルID）
	 * 実行順序は「処理→圧縮」。呼び出し側はリンクのIS_PROCESSED=1をcommitした後でのみ
	 * 入れること（process_work・S3 Putともcommit後）。未処理リンクのtmpは圧縮しない。
	 * compress_work側でも開始時と確定前に再確認するので、順序が崩れた投入は弾かれる
	 */
	public static void add_compress_queue(long file_id) throws InterruptedException {
		compress_queue.put(file_id);
	}

	/**
	 * 処理済みで削除待ちでないリンクが1件でもあるか。
	 * 圧縮対象はこの条件を満たす実体のみ（未処理・削除待ちだけの実体は圧縮しない）
	 */
	private static boolean has_live_processed_link(SQLC sql, long file_id) throws SQLException {
		Map<String, SQLValue>[] select = sql.select_execute(
			"SELECT `ID` FROM `DATA_LINK` WHERE `FILE` = ? AND `IS_PROCESSED` = 1 AND `IS_DELETED` = 0 LIMIT 1;",
			new Object[] { file_id }
		);
		return select.length > 0;
	}

	/**
	 * 初期化
	 */
	private static void init() {
		Main.logger.print(SeverityLevel.Informational, "ワーカーのためのデータを集めています");
		try {
			SQLC sql = SQL.new_connection();

			//処理中
			Map<String, SQLValue>[] process_select = sql.select_execute("SELECT `ID` FROM `DATA_LINK` WHERE `IS_PROCESSED` = 0;", new Object[0]);
			for (Map<String, SQLValue> row : process_select) {
				process_queue.put(long_value(row.get("ID")));
			}

			//削除中
			Map<String, SQLValue>[] deleted_select = sql.select_execute("SELECT `ID` FROM `DATA_LINK` WHERE `IS_DELETED` = 1;", new Object[0]);
			for (Map<String, SQLValue> row : deleted_select) {
				delete_queue.put(long_value(row.get("ID")));
			}

			//MimeType未判定（空文字）の既存ファイルを遡及判定する
			backfill_mimetype(sql);

			//圧縮途中で落ちた残骸を片付ける
			cleanup_compress_orphan(sql);

			//圧縮未処理のテキスト・JPEG・WebP/HEICファイルを圧縮キューへ集める（遡及圧縮）。
			//IS_COMPRESSEDは小さくならず破棄した場合も立つので、再試行はしない。
			//対象は処理済みで削除待ちでないリンクがある実体のみ。未処理リンクは処理完了時に
			//process_workから入るし、削除待ちだけの実体はdelete_workで消えるので圧縮しない
			Map<String, SQLValue>[] compress_select = sql.select_execute(
				"SELECT f.`ID`, f.`MIMETYPE` FROM `DATA_FILE` f WHERE f.`IS_COMPRESSED` = 0 AND f.`COMPRESS` = ? "
				+ "AND EXISTS (SELECT 1 FROM `DATA_LINK` l WHERE l.`FILE` = f.`ID` AND l.`IS_PROCESSED` = 1 AND l.`IS_DELETED` = 0);",
				new Object[] { CompressType.None.v }
			);
			for (Map<String, SQLValue> row : compress_select) {
				String mimetype = null;
				if (row.get("MIMETYPE").is_null() == false) mimetype = row.get("MIMETYPE").as_string();
				if (Compress.target_type(mimetype) != null) {
					compress_queue.put(long_value(row.get("ID")));
				}
			}

			sql.close();
		} catch (Exception ex) {
			ex.printStackTrace();
			Main.logger.print(SeverityLevel.Error, "ワーカーのためのデータ集めに失敗！");
		}
	}

	/**
	 * MIMETYPEが空文字の既存DATA_FILEを実ファイルから判定して埋める。
	 * unknownで確定した行は毎回読み直さないよう対象にしない。
	 * 圧縮済み実体は素の型が読めないので対象外。
	 */
	private static void backfill_mimetype(SQLC sql) throws Exception {
		Map<String, SQLValue>[] file_select = sql.select_execute(
			"SELECT `ID` FROM `DATA_FILE` WHERE `MIMETYPE` = '' AND `COMPRESS` = ?;",
			new Object[] { CompressType.None.v }
		);
		if (file_select.length == 0) return;

		int count = 0;
		for (Map<String, SQLValue> row : file_select) {
			long file_id = long_value(row.get("ID"));
			Path path = Config.Dir.Data.resolve(String.valueOf(file_id));
			if (Files.exists(path) == false) continue;

			//拡張子の補助にリンク名を1件借りる
			String name = null;
			Map<String, SQLValue>[] link_select = sql.select_execute(
				"SELECT `NAME` FROM `DATA_LINK` WHERE `FILE` = ? LIMIT 1;",
				new Object[] { file_id }
			);
			if (link_select.length > 0) name = link_select[0].get("NAME").as_string();

			String mimetype = MimeType.detect(path, name);
			sql.update_execute("UPDATE `DATA_FILE` SET `MIMETYPE` = ? WHERE `ID` = ?;", new Object[] { mimetype, file_id });
			count += 1;
		}
		sql.commit();
		Main.logger.print(SeverityLevel.Informational, "[ FILER ] MimeType未判定のファイル" + count + "件を遡及判定しました");
	}

	/**
	 * 圧縮途中で落ちた残骸を片付ける。
	 * COMPRESS=Noneなのに_CPが有る（列更新前に落ちた）→_CPを消す。
	 * COMPRESS=Zstdなのに素が残っている（列更新後に落ちた）→素を消す。
	 * 行が無い_CPも消す。
	 */
	private static void cleanup_compress_orphan(SQLC sql) throws Exception {
		if (Files.exists(Config.Dir.Data) == false) return;
		try (java.util.stream.Stream<Path> stream = Files.list(Config.Dir.Data)) {
			for (Path path : (Iterable<Path>)stream::iterator) {
				String name = path.getFileName().toString();
				if (name.endsWith("_CP") == false) continue;
				long file_id;
				try {
					file_id = Long.parseLong(name.substring(0, name.length() - 3));
				} catch (NumberFormatException ex) {
					continue;
				}
				Map<String, SQLValue>[] select = sql.select_execute(
					"SELECT `COMPRESS` FROM `DATA_FILE` WHERE `ID` = ?;",
					new Object[] { file_id }
				);
				if (select.length == 0 || long_value(select[0].get("COMPRESS")) == CompressType.None.v) {
					Files.deleteIfExists(path);
				} else {
					//圧縮済みが正なので素の残りを消す
					Files.deleteIfExists(Config.Dir.Data.resolve(String.valueOf(file_id)));
				}
			}
		}
	}

	/**
	 * ワーカーのメインループ
	 */
	private static void work() {
		try {
			while (true) {
				boolean did_work = false;

				Long process_link_id = process_queue.poll();
				if (process_link_id != null) {
					process_work(process_link_id);
					did_work = true;
				}

				Long delete_link_id = delete_queue.poll();
				if (delete_link_id != null) {
					delete_work(delete_link_id);
					did_work = true;
				}

				//何も無ければ1秒待つ（反応速度は不要）
				if (did_work == false) {
					Long link_id = process_queue.poll(1, TimeUnit.SECONDS);
					if (link_id != null) process_work(link_id);
				}
			}
		} catch (InterruptedException ex) {
			return;
		}
	}

	/**
	 * テキストファイルのzstd圧縮、JPEGのJPEG XL（非可逆）再エンコード、
	 * WebP（非可逆）・HEICのAVIF（非可逆）再エンコード。
	 * _CPへ圧縮して書き、検証し、COMPRESS列の更新をcommitしてから素を消す。
	 * 圧縮後が元以上なら_CPを破棄して素保存のまま（COMPRESS=None）。
	 * COMPRESS列は実体の形式、IS_COMPRESSEDは圧縮処理済み（破棄した場合も含む）を示す。
	 * JPEG XL・AVIFは非可逆で元へ戻らないため、検証は配信形式へ再エンコードできること、
	 * 寸法が変わっていないこと、そのサイズの計測まで。
	 * SIZE列は配信形式のサイズに更新し、HASHは元のまま残す。
	 * ※冪等性大事: どこで落ちても再実行で壊れない
	 */
	private static void compress_work(long file_id) {
		try {
			SQLC sql = SQL.new_connection();
			try {
				Map<String, SQLValue>[] select = sql.select_execute(
					"SELECT `COMPRESS`, `IS_COMPRESSED`, `MIMETYPE`, `SIZE`, `HASH` FROM `DATA_FILE` WHERE `ID` = ?;",
					new Object[] { file_id }
				);
				if (select.length == 0) return;
				//処理済みで削除待ちでないリンクが無い実体は圧縮しない（未処理・削除待ちのみ）。
				//処理済みフラグは立てない。処理完了や再アップロードで生き返れば、その時に再投入される
				if (has_live_processed_link(sql, file_id) == false) return;
				if (bool_value(select[0].get("IS_COMPRESSED"))) return;
				if (long_value(select[0].get("COMPRESS")) != CompressType.None.v) {
					//実体は圧縮済み形式なのにフラグが立っていない行（移行前等）は揃える
					sql.update_execute("UPDATE `DATA_FILE` SET `IS_COMPRESSED` = 1 WHERE `ID` = ?;", new Object[] { file_id });
					sql.commit();
					return;
				}
				String mimetype = null;
				if (select[0].get("MIMETYPE").is_null() == false) mimetype = select[0].get("MIMETYPE").as_string();
				CompressType target_type = Compress.target_type(mimetype);
				if (target_type == null) return;
				long size = long_value(select[0].get("SIZE"));
				byte[] hash = select[0].get("HASH").as_byte();

				Path plain_path = Compress.entity_path(file_id, CompressType.None);
				Path cp_path = Compress.entity_path(file_id, target_type);
				if (Files.exists(plain_path) == false) {
					Main.logger.print(SeverityLevel.Error, "[ FILER ] ファイル<" + file_id + ">の実体が無いので圧縮をスキップします");
					return;
				}

				//AVIF変換の対象絞り込み。WebPは中身で非可逆（Avif）と可逆（AvifLossless）に振り分ける。
				//アニメーションと、非可逆でアルファ付きのWebPはそのままにする
				String served_mimetype = mimetype;
				int[] dimensions = null;
				if (target_type == CompressType.Avif || target_type == CompressType.AvifLossless) {
					String base_mimetype = "";
					if (mimetype != null) base_mimetype = mimetype.split(";")[0].trim().toLowerCase(java.util.Locale.ROOT);
					if (base_mimetype.equals("image/webp")) {
						if (Compress.webp_is_lossless_still(plain_path)) {
							target_type = CompressType.AvifLossless;
						} else if (Compress.webp_is_lossy_still(plain_path)) {
							target_type = CompressType.Avif;
						} else {
							sql.update_execute("UPDATE `DATA_FILE` SET `IS_COMPRESSED` = 1 WHERE `ID` = ?;", new Object[] { file_id });
							sql.commit();
							Main.logger.print(SeverityLevel.Informational, "[ FILER ] ファイル<" + file_id + ">はアニメーション・アルファ付き等のためAVIF変換しません");
							return;
						}
					} else if (base_mimetype.equals("image/heic") || base_mimetype.equals("image/heif")) {
						if (Compress.heic_is_still(plain_path) == false) {
							sql.update_execute("UPDATE `DATA_FILE` SET `IS_COMPRESSED` = 1 WHERE `ID` = ?;", new Object[] { file_id });
							sql.commit();
							Main.logger.print(SeverityLevel.Informational, "[ FILER ] ファイル<" + file_id + ">はHEICシーケンスのためAVIF変換しません");
							return;
						}
					} else if (base_mimetype.equals("image/png")) {
						//16bit等は8bit RGBA比較で切り捨てを検出できないため対象外。APNGもここで弾く
						int bit_depth = Compress.png_bit_depth(plain_path);
						if (bit_depth < 1 || bit_depth > 8) {
							sql.update_execute("UPDATE `DATA_FILE` SET `IS_COMPRESSED` = 1 WHERE `ID` = ?;", new Object[] { file_id });
							sql.commit();
							Main.logger.print(SeverityLevel.Informational, "[ FILER ] ファイル<" + file_id + ">はビット深度" + bit_depth + "（またはAPNG）のためAVIF可逆変換しません");
							return;
						}
					}
					//振り分け後の実体パスを取り直す
					cp_path = Compress.entity_path(file_id, target_type);
					dimensions = Compress.image_dimensions(plain_path, mimetype);
					if (dimensions != null && (long)dimensions[0] * dimensions[1] > Config.Compress.AvifMaxPixels) {
						//上限を上げて再起動すれば拾われるよう、処理済みフラグは立てない
						Main.logger.print(SeverityLevel.Error, "[ FILER ] ファイル<" + file_id + ">は画素数が上限を超えるのでAVIF変換をスキップします（" + dimensions[0] + "x" + dimensions[1] + "）");
						return;
					}
					if (target_type == CompressType.Avif) {
						served_mimetype = Compress.avif_served_mimetype(mimetype);
					}
				}

				//前回の残りがあれば消してから書く
				Files.deleteIfExists(cp_path);
				long compressed_size;
				try {
					if (target_type == CompressType.JpegXl) {
						compressed_size = Compress.encode_jpeg_xl(plain_path, cp_path);
					} else if (target_type == CompressType.Avif) {
						compressed_size = Compress.encode_avif(plain_path, cp_path, mimetype);
					} else if (target_type == CompressType.AvifLossless) {
						compressed_size = Compress.encode_avif_lossless(plain_path, cp_path);
					} else {
						compressed_size = Compress.compress_file(plain_path, cp_path);
					}
				} catch (Compress.ToolMissingException ex) {
					//cjxl・ffmpegが無い環境では素保存のまま。処理済みフラグは立てず、
					//コマンドを入れて再起動すれば遡及圧縮で拾われる
					Files.deleteIfExists(cp_path);
					Main.logger.print(SeverityLevel.Error, "[ FILER ] ファイル<" + file_id + ">の圧縮をスキップします: " + ex.getMessage());
					return;
				} catch (Exception ex) {
					//CMYK・12bit・壊れた画像等、変換できないものは素保存で処理済みにする
					Files.deleteIfExists(cp_path);
					if (target_type == CompressType.JpegXl || target_type == CompressType.Avif || target_type == CompressType.AvifLossless) {
						sql.update_execute("UPDATE `DATA_FILE` SET `IS_COMPRESSED` = 1 WHERE `ID` = ?;", new Object[] { file_id });
						sql.commit();
						Main.logger.print(SeverityLevel.Error, "[ FILER ] ファイル<" + file_id + ">は" + target_type + "へ変換できないので素保存します: " + ex.getMessage());
						return;
					}
					throw ex;
				}

				//圧縮前のほうが小さければ圧縮は破棄する。
				//処理済みとして記録し、起動のたびに再試行しない
				if (compressed_size >= size) {
					Files.deleteIfExists(cp_path);
					sql.update_execute("UPDATE `DATA_FILE` SET `IS_COMPRESSED` = 1 WHERE `ID` = ?;", new Object[] { file_id });
					sql.commit();
					return;
				}

				long served_size = size;
				if (target_type == CompressType.JpegXl || target_type == CompressType.Avif) {
					//非可逆なのでハッシュは一致しない。配信形式へ再エンコードできること、
					//寸法が変わっていないこと、配信形式のサイズ（SIZE列へ入れる）を検証する
					Path verify_path = null;
					try {
						if (target_type == CompressType.JpegXl) {
							verify_path = Compress.decode_jpeg_xl_temp(cp_path);
						} else {
							verify_path = Compress.decode_avif_temp(cp_path, served_mimetype);
						}
						served_size = Files.size(verify_path);
						//配信形式のマジックバイト確認
						byte[] magic = new byte[12];
						int magic_length;
						try (FileInputStream fis = new FileInputStream(verify_path.toFile())) {
							magic_length = fis.read(magic);
						}
						if (served_mimetype.equals("image/webp")) {
							if (magic_length < 12
								|| new String(magic, 0, 4, java.nio.charset.StandardCharsets.US_ASCII).equals("RIFF") == false
								|| new String(magic, 8, 4, java.nio.charset.StandardCharsets.US_ASCII).equals("WEBP") == false) {
								throw new Exception("再エンコード結果がWebPではありません");
							}
						} else {
							if (magic_length < 2 || magic[0] != (byte)0xFF || magic[1] != (byte)0xD8) {
								throw new Exception("再エンコード結果がJPEGではありません");
							}
						}
						//寸法が変わっていたら壊れている（HEICグリッドのタイルだけ拾った等）ので捨てる。
						//回転メタデータで縦横が入れ替わる場合もここで弾かれて素保存になる
						if (dimensions != null) {
							int[] served_dimensions = Compress.image_dimensions(verify_path, served_mimetype);
							if (served_dimensions == null
								|| served_dimensions[0] != dimensions[0]
								|| served_dimensions[1] != dimensions[1]) {
								throw new Exception("再エンコード結果の寸法が元と違います");
							}
						}
					} catch (Compress.ToolMissingException ex) {
						//展開コマンドが無いと配信できないので圧縮自体を諦める。フラグは立てない
						Files.deleteIfExists(cp_path);
						Main.logger.print(SeverityLevel.Error, "[ FILER ] ファイル<" + file_id + ">の圧縮をスキップします: " + ex.getMessage());
						return;
					} catch (Exception ex) {
						Files.deleteIfExists(cp_path);
						sql.update_execute("UPDATE `DATA_FILE` SET `IS_COMPRESSED` = 1 WHERE `ID` = ?;", new Object[] { file_id });
						sql.commit();
						Main.logger.print(SeverityLevel.Error, "[ FILER ] ファイル<" + file_id + ">の" + target_type + "検証に失敗したので素保存します: " + ex.getMessage());
						return;
					} finally {
						if (verify_path != null) Files.deleteIfExists(verify_path);
					}
				} else if (target_type == CompressType.AvifLossless) {
					//可逆であることの確認。元の形式へ戻し、元と戻したものを
					//8bit RGBAへデコードしてハッシュとバイト数（寸法）が完全一致するか検証する。
					//一致しなければ可逆でないので破棄して素保存にする
					Path verify_path = null;
					try {
						verify_path = Compress.decode_avif_lossless_temp(cp_path, served_mimetype);
						served_size = Files.size(verify_path);
						if (dimensions != null) {
							int[] served_dimensions = Compress.image_dimensions(verify_path, served_mimetype);
							if (served_dimensions == null
								|| served_dimensions[0] != dimensions[0]
								|| served_dimensions[1] != dimensions[1]) {
								throw new Exception("再エンコード結果の寸法が元と違います");
							}
						}
						String[] original_pixel = Compress.pixel_hash(plain_path);
						String[] served_pixel = Compress.pixel_hash(verify_path);
						if (original_pixel[0].equals(served_pixel[0]) == false
							|| original_pixel[1].equals(served_pixel[1]) == false) {
							throw new Exception("ピクセルが元と完全一致しません（可逆でない）");
						}
					} catch (Compress.ToolMissingException ex) {
						Files.deleteIfExists(cp_path);
						Main.logger.print(SeverityLevel.Error, "[ FILER ] ファイル<" + file_id + ">の圧縮をスキップします: " + ex.getMessage());
						return;
					} catch (Exception ex) {
						Files.deleteIfExists(cp_path);
						sql.update_execute("UPDATE `DATA_FILE` SET `IS_COMPRESSED` = 1 WHERE `ID` = ?;", new Object[] { file_id });
						sql.commit();
						Main.logger.print(SeverityLevel.Error, "[ FILER ] ファイル<" + file_id + ">の" + target_type + "検証に失敗したので素保存します: " + ex.getMessage());
						return;
					} finally {
						if (verify_path != null) Files.deleteIfExists(verify_path);
					}
				} else {
					//解凍してハッシュが元と一致するか検証する
					Blake3Digest digest = new Blake3Digest(256);
					try (java.io.InputStream in = Compress.open_input(cp_path, CompressType.Zstd)) {
						byte[] buffer = new byte[65536];
						int rl;
						while ((rl = in.read(buffer)) != -1) {
							digest.update(buffer, 0, rl);
						}
					}
					byte[] verify_hash = new byte[32];
					digest.doFinal(verify_hash, 0);
					if (java.util.Arrays.equals(hash, verify_hash) == false) {
						Files.deleteIfExists(cp_path);
						Main.logger.print(SeverityLevel.Error, "[ FILER ] ファイル<" + file_id + ">の圧縮検証に失敗したので破棄しました");
						return;
					}
				}

				//圧縮中に削除された（生きている処理済みリンクが無くなった）場合は確定しない。
				//_CPを捨てれば、素と行の後始末はdelete_work側に任せられる。
				//この確認の後に削除が割り込んでも、_CPは既に有るのでdelete_workが素と一緒に消す
				if (has_live_processed_link(sql, file_id) == false) {
					Files.deleteIfExists(cp_path);
					Main.logger.print(SeverityLevel.Informational, "[ FILER ] ファイル<" + file_id + ">は圧縮中に削除されたので圧縮を破棄しました");
					return;
				}

				//COMPRESS列を切り替えてcommitしてから素を消す。
				//commit前に落ちれば_CPが残骸として起動時に消え、素が正のまま。
				//commit後に落ちれば素が残骸として起動時に消え、_CPが正になる。
				//非可逆画像はSIZE列を配信形式のサイズへ、MIMETYPEを配信形式へ更新する
				//（HEIC→JPEG配信の場合に変わる。HASHは元のまま）
				sql.update_execute("UPDATE `DATA_FILE` SET `COMPRESS` = ?, `IS_COMPRESSED` = 1, `SIZE` = ?, `MIMETYPE` = ? WHERE `ID` = ?;", new Object[] { target_type.v, served_size, served_mimetype, file_id });
				sql.commit();
				Files.deleteIfExists(plain_path);

				Main.logger.print(SeverityLevel.Ok, "[ FILER ] ファイル<" + file_id + ">を" + target_type + "圧縮しました（" + size + "→" + compressed_size + "バイト）");
			} catch (Exception ex) {
				sql.rollback();
				throw ex;
			} finally {
				sql.close();
			}
		} catch (Exception ex) {
			ex.printStackTrace();
			Main.logger.print(SeverityLevel.Error, "[ FILER ] ﾜｰｶｰはﾌｧｲﾙ<" + file_id + ">の圧縮に失敗しました。");
		}
	}

	/**
	 * 処理
	 * ※冪等性大事
	 */
	private static void process_work(long link_id) {
		Blake3Digest digest = new Blake3Digest(256);
		byte[] buffer = new byte[8192];
		int rl;

		Path path = Config.Dir.Tmp.resolve(String.valueOf(link_id));
		int phase = 0;//←冪等性のために用意したけど不要だったかも

		//無いと思うがファイルがなければ無視
		if (Files.exists(path) == false) return;

		try {
			//ファイルを開く(フェーズ0)
			FileInputStream fis = new FileInputStream(path.toFile());
			phase += 1;

			//ハッシュ値計算(フェーズ1)。ついでにMimeType判定用の先頭も取る
			byte[] head = new byte[MimeType.HEAD_SIZE];
			int head_length = 0;
			while ( ( rl = fis.read(buffer) ) != -1 ) {
				digest.update(buffer, 0, rl);
				if (head_length < MimeType.HEAD_SIZE) {
					int copy_length = Math.min(rl, MimeType.HEAD_SIZE - head_length);
					System.arraycopy(buffer, 0, head, head_length, copy_length);
					head_length += copy_length;
				}
			}
			fis.close();
			phase += 1;

			//ハッシュ値(フェーズ2)
			byte[] hash = new byte[32];
			digest.doFinal(hash, 0);
			phase += 1;

			//SQL(フェーズ3)
			SQLC sql = SQL.new_connection();
			phase += 1;

			try {
				//MimeType判定（拡張子の補助にリンク名を使う）
				String link_name = null;
				Map<String, SQLValue>[] link_select = sql.select_execute("SELECT `NAME` FROM `DATA_LINK` WHERE `ID` = ?;", new Object[] { link_id });
				if (link_select.length > 0) link_name = link_select[0].get("NAME").as_string();
				String mimetype = MimeType.detect(head, head_length, link_name);

				//ファイルテーブルから、ハッシュ値で検索をかける(フェーズ4)
				Map<String, SQLValue>[] file_select = sql.select_execute("SELECT `ID`, `MIMETYPE` FROM `DATA_FILE` WHERE `HASH` = ?;", new Object[] { hash });
				phase += 1;

				long file_id;
				//同じハッシュ値のファイルは有る？
				if (file_select.length == 0) {
					//無い
					file_id = SnowFlake.gen();

					//無いので新規にファイルを登録する(フェーズ5)
					sql.update_execute("INSERT INTO `DATA_FILE` (`ID`, `COMPRESS`, `MIMETYPE`, `SIZE`, `HASH`) VALUES (?, ?, ?, ?, ?)", new Object[] {
						file_id, CompressType.None.v, mimetype, path.toFile().length(), hash
					});
					phase += 1;

					//リンクにファイルを紐付ける(フェーズ6)
					sql.update_execute("UPDATE `DATA_LINK` SET `FILE` = ?, `IS_PROCESSED` = 1 WHERE `ID` = ?;", new Object[] { file_id, link_id });
					phase += 1;

					//tmpにあるリンクをファイルとして複写する(フェーズ7)。
					//移動ではなく複写なのは、commit前に落ちてもtmpが残って再処理できる形にするため。
					//tmpの削除はcommit後。commit前に消すと、ロールバック時に未処理リンクだけ残って
					//実体がどこにも無いまま二度と処理されなくなる
					Files.copy(path, Config.Dir.Data.resolve(String.valueOf(file_id)), StandardCopyOption.REPLACE_EXISTING);
					phase += 1;

					Main.logger.print(SeverityLevel.Ok, "[ FILER ] リンク<" + link_id + ">を処理し、ファイル<" + file_id + ">として新規登録しました");
				} else {
					//有る
					file_id = long_value(file_select[0].get("ID"));

					//既存ファイルのMimeTypeが未判定なら今回の判定で埋める
					String existing_mimetype = null;
					if (file_select[0].get("MIMETYPE").is_null() == false) existing_mimetype = file_select[0].get("MIMETYPE").as_string();
					if (MimeType.is_unknown(existing_mimetype) && MimeType.is_unknown(mimetype) == false) {
						sql.update_execute("UPDATE `DATA_FILE` SET `MIMETYPE` = ? WHERE `ID` = ?;", new Object[] { mimetype, file_id });
					}

					//あるのでリンクをファイルに紐付ける(フェーズ5)
					sql.update_execute("UPDATE `DATA_LINK` SET `FILE` = ?, `IS_PROCESSED` = 1 WHERE `ID` = ?;", new Object[] { file_id, link_id });
					phase += 1;

					//既存のtmpにあるリンクの削除はcommit後(フェーズ6)。理由は新規登録側と同じ
					phase += 1;

					Main.logger.print(SeverityLevel.Ok, "[ FILER ] リンク<" + link_id + ">を処理し、ファイル<" + file_id + ">に紐づけました。");
				}

				sql.commit();

				//commitが確定してからtmpを消す。ここで落ちても処理済みリンクと実体は残り、
				//tmpの残骸が残るだけ（再処理はされない）。消せなくても処理自体は成功扱い
				try {
					Files.deleteIfExists(path);
				} catch (Exception ex) {
					ex.printStackTrace();
				}

				//圧縮キューへ（テキスト・JPEGかどうかの対象判定はcompress_work側）
				compress_queue.put(file_id);
			} catch (Exception ex) {
				sql.rollback();
				throw ex;
			} finally {
				sql.close();
			}
		} catch (Exception ex) {
			ex.printStackTrace();
			Main.logger.print(SeverityLevel.Error, "[ FILER ] ﾜｰｶｰはﾘﾝｸ<"+link_id+">の処理を試行しましたが、ﾌｪｰｽﾞ"+phase+"で失敗しました。");
		}
	}

	private static void delete_work(long link_id) {
		try {
			SQLC sql = SQL.new_connection();

			try {
				//削除予定のリンクのファイルIDを取る
				Map<String, SQLValue>[] link_select = sql.select_execute("SELECT `FILE` FROM `DATA_LINK` WHERE `ID` = ?;", new Object[] { link_id });
				if (link_select.length == 0) return;
				long file_id = long_value(link_select[0].get("FILE"));

				//リンクを物理削除
				sql.update_execute("DELETE FROM `DATA_LINK` WHERE `ID` = ? LIMIT 1;", new Object[] { link_id });

				//同じファイルIDを参照しているリンクが有るか？
				Map<String, SQLValue>[] link_fileid_select = sql.select_execute("SELECT `ID` FROM `DATA_LINK` WHERE `FILE` = ?;", new Object[] { file_id });
				boolean delete_entity = link_fileid_select.length == 0;
				if (delete_entity) {
					//参照しているファイルはないのでファイルも消す
					sql.update_execute("DELETE FROM `DATA_FILE` WHERE `ID` = ? LIMIT 1;", new Object[] { file_id });
				}

				sql.commit();

				//実体の物理削除はcommit後。commit前に消すと、ロールバック時に行だけ戻って
				//実体の無い壊れたリンクが残る。commit後に落ちた場合は孤児実体が残るだけ
				if (delete_entity) {
					Files.deleteIfExists(Compress.entity_path(file_id, CompressType.None));
					Files.deleteIfExists(Compress.entity_path(file_id, CompressType.Zstd));
					Main.logger.print(SeverityLevel.Ok, "[ FILER ] リンク<" + link_id + ">を削除し、ファイル<"+file_id+">を物理削除しました");
				} else {
					Main.logger.print(SeverityLevel.Ok, "[ FILER ] リンク<" + link_id + ">を物理削除しました");
				}
			} catch (Exception ex) {
				sql.rollback();
				throw ex;
			} finally {
				sql.close();
			}
		} catch (Exception ex) {
			ex.printStackTrace();
			Main.logger.print(SeverityLevel.Error, "[ FILER ] ﾜｰｶｰはﾘﾝｸ<"+link_id+">の削除を試行しましたが、失敗しました。");
		}
	}

	//DBの列型でInteger/Long等が変わるので、Number経由で読む（TINYINTのCOMPRESS等）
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

	//BOOLEAN列はBooleanで返ることがあるので、型に依存しない形で読む
	private static boolean bool_value(SQLValue value) {
		Object object = value.as_object();
		if (object instanceof Boolean) return ((Boolean)object).booleanValue();
		if (object instanceof Number) return ((Number)object).longValue() != 0;
		return "1".equals(String.valueOf(object)) || "true".equalsIgnoreCase(String.valueOf(object));
	}
}
