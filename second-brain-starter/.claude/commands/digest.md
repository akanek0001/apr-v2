---
description: URL(記事/動画/SNS)やPDFを要約し、既存知識と結びつけて保存する
argument-hint: <URL またはファイルパス>
---
対象: $ARGUMENTS

1. 内容を取得する。種別は URL から判定: 記事 → `40_Resources/Articles/`、動画 → `Videos/`、SNS → `Social/`、PDF → 内容に応じて `Articles/` か `Books/`
   - 公開 Web ページは Firecrawl の `firecrawl_scrape` で本文を markdown として取得する。使えない・失敗した時は通常の Web 取得に切り替え、どちらで取得したかを報告する
   - ログインが必要なページ、社内・ローカルの URL、トークン等を含む URL、手元のファイルは Firecrawl に送らない(`CLAUDE.md` の「Web取得」参照)
   - 動画は字幕・文字起こしが取れた時だけ要約。取れなければその旨を書き、要約を捏造しない
   - SNS などログインが必要で取得できない場合は、取得できなかったと伝え、本文の貼り付けを依頼する
2. `Templates/Resource.md` に沿ってノートを作る(要約 / 要点 / 出典は必須。「自分の考え」欄は空欄のまま残し、私に書かせる)
3. vault を検索し、関連ノートを2件以上 `[[ ]]` でリンクする
4. 作成したパスと、リンクした関連ノートを報告する
