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

## WebP・HEICのAVIF圧縮

JPEG以外の非可逆画像（WebP非可逆・HEIC）の実体は、FilerWorkerがAVIFへ非可逆再エンコードする（るみ指定2026-12-17）。圧縮済み実体は `Data/<ID>_CP` に置き、`DATA_FILE.COMPRESS` が 3（Avif）になる。圧縮後が元以上なら破棄して素保存のまま。変換できないものも素保存で処理済み（IS_COMPRESSED）にする。

対象外はそのまま素保存する: 既にAVIFのもの（再変換は劣化が増えるだけ）、アニメーションWebP・HEICシーケンス、アルファ付きの非可逆WebP（ffmpegのlibaomはアルファ付きAVIFを作れずアルファが落ちるため）。可逆画像は下記のAVIF可逆圧縮の対象。

非可逆なので元へは戻らない。配信（GetServer / S3 Get）は元の形式へ再エンコードして返し、Rangeもその形式に対して効く。HEICだけは再エンコード手段が重く互換性も悪いためJPEGで配信し、MIMETYPE列もimage/jpegへ書き換える。HEADは展開せず、SIZE列（圧縮時に計測した配信形式のサイズ）を返す。HASH/ETagは元アップロードのBLAKE3のまま。変換前後で寸法が変わっていたら壊れているとみなして破棄する（HEICグリッドのタイルだけ拾った場合の検出）。

変換には外部コマンド `ffmpeg`（libaom・libwebp入り）が必要。Debian/Ubuntuなら `apt install ffmpeg`。コマンドや必要なエンコーダが無い環境では圧縮を諦めて素保存のままにし、処理済みフラグは立てない（入れて再起動すれば遡及圧縮で拾われる）。ただし圧縮済み実体がある状態で `ffmpeg` を消すと配信できなくなるので注意。AVIFエンコードは重い（1920x1080のPNG可逆でエンコードだけで数秒、still-picture・cpu-used 6）ため、圧縮は処理・削除キューとは別の専用スレッドで回す。スレッド数は `COMPRESS.THREADS`（既定2）。libaom自体もCPUを並列に使うので、増やしすぎると配信や他サービスと競合する。画素数が上限を超える画像は変換しない。

Config.ini（任意設定）:

```ini
[COMPRESS]
FFMPEG="ffmpeg"
AVIF_CRF=32
WEBP_QUALITY=85
AVIF_MAX_PIXELS=50000000
THREADS=2
DECODE_CACHE_MAX_MB=1024
DECODE_CACHE_TTL_HOURS=24
```

- `FFMPEG`: コマンドのパス。既定はPATHから探す
- `AVIF_CRF`: libaom-av1のCRF（0〜63、大きいほど小さい）。既定32
- `WEBP_QUALITY`: 配信時にWebPへ再エンコードする品質。既定85
- `AVIF_MAX_PIXELS`: これより画素数が多い画像はAVIF変換しない。既定50000000（50MP）。上限を上げて再起動すれば遡及圧縮で拾われる
- `THREADS`: 圧縮専用スレッド数。既定2。処理・削除キューは別スレッドなので圧縮中も止まらない。実行順序は処理→圧縮で、圧縮対象は処理済み（`IS_PROCESSED=1`）で削除待ちでないリンクがある実体のみ。未処理リンクのtmpと削除待ちだけの実体は圧縮せず、圧縮中に削除された場合は確定前に破棄する
- `DECODE_CACHE_MAX_MB`: 配信時にJPEG XL・AVIF実体を元の形式へ展開した結果を `Tmp/decode_cache/` に置くキャッシュの上限（MB）。既定1024。展開は外部コマンドで重く、同じ実体へのアクセスが集中しても展開は1回だけに絞る。上限を超えたら最終アクセスの古い順に消す
- `DECODE_CACHE_TTL_HOURS`: 配信展開キャッシュの保持時間（時間）。既定24（1日）。最終アクセスからこれを過ぎたものは、容量に関わらず定期掃除（1時間ごと）で消す。0以下で期限切れ削除なし

## 可逆画像のAVIF可逆圧縮

可逆画像（PNG・WebP可逆・BMP）の実体は、FilerWorkerがAVIF可逆モードで圧縮する（るみ指定2026-12-17）。圧縮済み実体は `Data/<ID>_CP` に置き、`DATA_FILE.COMPRESS` が 4（AvifLossless）になる。圧縮後が元以上なら破棄して素保存のまま。変換できないものも素保存で処理済み（IS_COMPRESSED）にする。

libaomの可逆はCRF 0で効く（`-lossless`だけでは非可逆になる）。ffmpegのlibaomはアルファ付きAVIFを作れないため、アルファは2つ目のグレースケールストリームに分けて入れ、配信時にalphamergeで戻す（実体は内部形式）。配信（GetServer / S3 Get）は元の形式（PNG・WebP可逆・BMP）へ戻して返し、Rangeもその形式に対して効く。HEADは展開せずSIZE列（圧縮時に計測した配信形式のサイズ）を返す。HASH/ETagは元アップロードのBLAKE3のまま、MIMETYPEも元のまま。

可逆であることは圧縮確定前に確認する: 元と「元の形式へ戻したもの」を8bit RGBAへデコードしてハッシュとバイト数（寸法）が完全一致しなければ破棄して素保存にする。そのため16bit等の深いビット深度のPNGは対象外（切り捨てを可逆と誤認しないため）。アニメーション（APNG/GIF/WebPアニメ）も対象外。GIFは配信時のパレット再生成でピクセル一致が保証しにくいため静止画でも対象外。

変換には外部コマンド `ffmpeg`（libaom・libwebp入り）が必要。コマンドや必要なエンコーダが無い環境では圧縮を諦めて素保存のままにし、処理済みフラグは立てない（入れて再起動すれば遡及圧縮で拾われる）。画素数上限は `AVIF_MAX_PIXELS` を共用する。

## RDSCP

RDSCP（RDS Controle Protocol）はRNTP（UDP、既定9502番）の上で動くLAN内専用のファイル操作プロトコル。認証は無く、非公開リンクも取得できる。RNTPメッセージ1つ＝RDSCPフレーム1つで、数値はビッグエンディアン。コマンドはPING / UPLOAD（同名上書き不可、非公開で登録）/ DELETE / GETMETA / GETDATA。GETDATAの引数RSDFに `RANGE_START` / `RANGE_END`（配信形式に対する開始・終了位置、両端含む）を入れると部分取得できる。圧縮実体は展開して元の形式で返す。

UPLOADのデータ本体とGETDATAの本文は1024KiBずつのチャンクで流す。RNTPメッセージ同士の到着順は保証されないため、送る側は1チャンクごとにRNTPの送信成功（既読）を待ってから次を送る。UPLOADのデータフレームは応答と同じ形で `[トランザクションID(u32)][0x11][本文長(u32)][オフセット(u64)][データ]`。

クライアントはlibjrumiserverの `RDSCPClient` を使う。

Config.ini（任意設定）:

```ini
[RDSCP]
PORT=9502
```
