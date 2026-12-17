package jp.co.rumishistem.rds.Type;

public enum CompressType {
	None(0),
	Zstd(1),
	//JPEGを非可逆JPEG XLへ再エンコードした実体。配信時はJPEGへ再エンコードして返す
	JpegXl(2),
	//JPEG以外の非可逆画像（WebP非可逆・HEIC）をAVIFへ再エンコードした実体。
	//配信時は元の形式（WebP）かJPEG（HEIC）へ再エンコードして返す
	Avif(3),
	//可逆画像（PNG・WebP可逆・BMP）をAVIF可逆モード（libaom CRF 0）で圧縮した実体。
	//アルファは2つ目のストリーム（グレースケール）に分けて入れる。
	//配信時は元の形式へ戻して返し、圧縮確定前にピクセル完全一致を検証する
	AvifLossless(4)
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
