# RumiDataServer

## 公開配信（GetServer）とNGINX

GetServerをNGINXのリバースプロキシ後ろに置く場合、接続元IPが全てNGINX（127.0.0.1等）に見え、IPごとの同時接続上限が全体の上限になってしまう。Forwardedヘッダー（RFC 7239）で実クライアントIPを渡し、RDS側で信用する設定にすること。

Config.ini:

```ini
[GET]
HOST="127.0.0.1"
PORT=9001
TRUST_FORWARDED=true
TRUSTED_PROXY="127.0.0.1,::1"
```

- `TRUST_FORWARDED`: 既定 `false`。`true` のときだけForwarded / X-Forwarded-Forを見る
- `TRUSTED_PROXY`: Forwardedを信用する接続元プロキシのIP（カンマ区切り）。既定はループバックのみ。NGINXが別ホストならそのIPを書く。ここに一致しない接続元からのForwardedは偽装として無視する

NGINX側:

```nginx
location / {
	proxy_pass http://127.0.0.1:9001;
	proxy_set_header Forwarded "for=$remote_addr;proto=$scheme;host=$host";
	proxy_set_header X-Forwarded-For $remote_addr;
	proxy_buffering off;
}
```

`proxy_buffering off` を付けないとNGINXが応答を溜め込んでしまい、同一ファイル5クライアントずつのローテーション配信が効かなくなる。

## テキストファイルの圧縮

テキスト系MimeType（text/*、application/json、application/xml、image/svg+xml、+json/+xml）の実体は、FilerWorkerがzstd（レベル10）で圧縮する。圧縮済み実体は `Data/<ID>_CP` に置き、`DATA_FILE.COMPRESS` が 1（Zstd）になる。0 は無圧縮。圧縮後が元以上なら破棄して素保存のまま。配信（GetServer / S3 Get）は解凍して元の内容・サイズで返し、Rangeも解凍後に対して効く。ETagは元のBLAKE3のまま。

zstdはzstd-jni（ネイティブライブラリ同梱）。Java 25では起動時にnative accessの警告が出るので、`--enable-native-access=ALL-UNNAMED` を付けて起動するのが望ましい。

## JPEGのJPEG XL圧縮

JPEG（image/jpeg）の実体は、FilerWorkerがJPEG XLへ非可逆再エンコードする（画質劣化は許容、るみ指定2026-12-17）。圧縮済み実体は `Data/<ID>_CP` に置き、`DATA_FILE.COMPRESS` が 2（JpegXl）になる。圧縮後が元以上なら破棄して素保存のまま。CMYK・12bit・壊れたJPEG等、変換できないものも素保存で処理済み（IS_COMPRESSED）にする。

非可逆なので元JPEGへは戻らない。配信（GetServer / S3 Get）はJPEGへ再エンコードして返し、RangeもそのJPEGに対して効く。HEADは展開せず、SIZE列（圧縮時に計測した配信JPEGのサイズ）を返す。MIMETYPEはimage/jpegのまま、HASH/ETagは元アップロードのBLAKE3のまま（重複排除の同一性として使う）。同じJPEGを再アップロードしても既存実体へ紐付く。

変換には外部コマンド `cjxl` / `djxl`（libjxl-tools）が必要。Debian/Ubuntuなら `apt install libjxl-tools`。コマンドが無い環境では圧縮を諦めて素保存のままにし、処理済みフラグは立てない（入れて再起動すれば遡及圧縮で拾われる）。ただし圧縮済み実体がある状態で `djxl` を消すと配信できなくなるので注意。

Config.ini（任意設定）:

```ini
[COMPRESS]
CJXL="cjxl"
DJXL="djxl"
JPEG_XL_DISTANCE="2.0"
JPEG_QUALITY=85
```

- `CJXL` / `DJXL`: コマンドのパス。既定はPATHから探す
- `JPEG_XL_DISTANCE`: cjxlのdistance（JND単位、0が無劣化、大きいほど小さい）。既定 `2.0`、effortは7固定
- `JPEG_QUALITY`: 配信時にJPEGへ再エンコードする品質。既定85
