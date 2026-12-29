# shelfgate

**Plain files on disk. S3 & GCS on the wire.**

shelfgate は、ふつうのディレクトリを Amazon S3 と Google Cloud Storage の API で公開します。
バケットはディレクトリ、オブジェクトはファイルなので、shelfgate の有無にかかわらず
`ls`、`cp`、`rsync`、`tar` でデータを扱えます。

[English](README.md) · [設計（英語）](docs/design.md)

* **独自フォーマットなし**：Content-Type などのメタデータは別ディレクトリに置きます。手でコピーしたファイルも、すぐオブジェクトとして見えます。
* **安全な書き込み**：ディスクに同期してから一度に置き換えるため、クラッシュしても書きかけのオブジェクトは残りません。
* **2 つのプロトコルで同じファイル**：S3 の SDK で書き、GCS の SDK で読めます。
* **コンテナ 1 つ**：データベースもクラスタも管理画面もありません。

単一サーバー向けです。データの複製はしないので、冗長化は RAID、ZFS、クラウドボリュームなどで行ってください。

## クイックスタート

```console
$ mkdir storage
$ export SHELFGATE_SECRET_KEY=$(openssl rand -hex 20)
$ docker run -d --name shelfgate --restart unless-stopped --stop-timeout 30 \
    --user $(id -u):$(id -g) -v "$PWD/storage:/data" -p 9000:9000 -p 9001:9001 \
    -e SHELFGATE_ACCESS_KEY=admin -e SHELFGATE_SECRET_KEY ghcr.io/codelibs/shelfgate:v0.1.0
```

イメージは amd64 と arm64 に対応しています。Docker Compose で自分でビルドする場合は次のとおりです。

```console
$ git clone https://github.com/codelibs/shelfgate.git && cd shelfgate
$ mkdir storage
$ export SHELFGATE_SECRET_KEY=$(openssl rand -hex 20)
$ SHELFGATE_UID=$(id -u) SHELFGATE_GID=$(id -g) docker compose up -d
```

S3 は `http://localhost:9000`、GCS は `http://localhost:9001` で待ち受けます。
信頼できないネットワークに公開するときは、TLS 対応のリバースプロキシを前に置いてください。
`Host` ヘッダーは S3 の署名対象なので、変更せずに渡す必要があります。
また、GCS の大きなアップロードのために `X-Forwarded-Proto: https` を設定してください。

## GCS の鍵

GCS の SDK はサービスアカウントの鍵ファイルで認証します。既存ユーザー用の鍵は次のように発行します。

```console
$ docker exec shelfgate shelfgate gcs-key --user admin --endpoint http://localhost:9001 > key.json
```

Docker Compose で起動した場合は、`docker exec` を `docker compose exec` に置き換えてください。

Python、Java、Go、Node の SDK に加え、gcloud、gcsfuse、gcsfs、rclone、Terraform で動作を確認しています。
クライアントごとの設定は [README.md](README.md#google-cloud-storage) にあります。署名付き URL（V2、V4）も同じ鍵で使えます。

## ブラウザーから直接アップロードする

Web アプリのページから署名付き URL でアップロードするときは、設定ファイルにそのサイトのオリジンを書きます。

```toml
[cors]
origins = ["https://app.example.com"]
```

設定項目、対応 API、制約、`fsck` の使い方は [README.md](README.md) を参照してください。

## Fess から使う

[Fess](https://fess.codelibs.org/ja/) のストレージ画面、クロール対象、OpenSearch スナップショットの保存先として使えます。
Fess 15.10 の GCS クライアントは、エンドポイントを指定すると認証しないため、S3 での接続を推奨します。

* **プラグイン**：Fess 15.9 以降は、ストレージ画面と `s3://` のクロールに `fess-storage-s3` プラグインが必要です。
* **ストレージ画面**：種別「自動」、エンドポイント `http://shelfgate:9000`、アクセスキー、シークレットキー、バケットを設定します。
* **ファイルクロール**：パスに `s3://<バケット>/`、設定パラメーターに次を指定します。`access = "read"` のユーザーで十分です。

  ```
  client.endpoint=http://shelfgate:9000
  client.accessKey=fess
  client.secretKey=...
  client.region=us-east-1
  ```

* **スナップショット**：`repository-s3` プラグインと `s3.client.default.path_style_access: true` を使います。

詳細は [README.md](README.md#fess) を参照してください。

## ライセンス

[Apache License 2.0](LICENSE)
