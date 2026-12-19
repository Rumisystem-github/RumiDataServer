package jp.co.rumishistem.rds.Type;

import java.io.*;
import java.nio.file.*;
import jp.co.rumishistem.libjrumiserver.SnowFlake;
import jp.co.rumishistem.rds.Config;

public class FilerUploadSession {
	public final long link_id;
	public final String bucket;
	public final String name;
	public final boolean is_public;

	private FileOutputStream fos;

	/**
	 * アップロードセッション
	 */
	public FilerUploadSession(String bucket, String name, boolean is_public) throws IOException {
		this.bucket = bucket;
		this.name = name;
		this.is_public = is_public;

		this.link_id = SnowFlake.gen();

		final Path path = Config.Dir.Tmp.resolve( String.valueOf(link_id) );

		Files.createFile(path);

		fos = new FileOutputStream(path.toFile());
	}

	/**
	 * 書き込み
	 */
	public void write(byte[] data) throws IOException {
		fos.write(data);
		fos.flush();
	}

	/**
	 * 終了
	 */
	public void end() throws IOException {
		fos.close();
	}

	/**
	 * 取消し。tmpファイルを消す
	 */
	public void cancel() throws IOException {
		try {
			fos.close();
		} finally {
			Files.deleteIfExists(Config.Dir.Tmp.resolve(String.valueOf(link_id)));
		}
	}
}
