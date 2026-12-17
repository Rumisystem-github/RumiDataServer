package jp.co.rumishistem.rds.Type;

public enum CompressType {
	None(0),
	Zstd(1),
	//JPEGを非可逆JPEG XLへ再エンコードした実体。配信時はJPEGへ再エンコードして返す
	JpegXl(2),
	//JPEG以外の非可逆画像（WebP非可逆・HEIC）をAVIFへ再エンコードした実体。
	//配信時は元の形式（WebP）かJPEG（HEIC）へ再エンコードして返す
	Avif(3)
	;

	public final int v;

	private CompressType(int v) {
		this.v = v;
	}

	public static CompressType from_value(int v) {
		for (CompressType t : values()) {
			if (t.v == v) return t;
		}

		throw new IllegalArgumentException("知らない値が来た: " + v);
	}
}
