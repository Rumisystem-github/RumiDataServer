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
