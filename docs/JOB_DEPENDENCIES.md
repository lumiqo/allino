# 子ジョブ完了による親ジョブの自動再実行（設計案）

状態: 実装済み（SQLite）。PostgreSQL 移植は別作業。
本番 DB への migration や稼働サービスの切替は行っていない。

## 目的と範囲

SQL ジョブが未完了の子を待つとき、親を永続的な waiting に移す。
待機対象の子が全て終端状態になったトランザクションで親を queued に戻す。
その後、通常の worker が親の同じ handler・input・job key を先頭から実行する。
Go のスタックや goroutine は保存しない。

対象は worker が lease を取得して実行する SQL ジョブ（async / dispatch）と standalone SQLQueue。
JobPendingError を返した実行中の SQL Job は、設定によらず自動的に待機する。
通常の Go 関数は独立した再実行単位にならず、pending が伝播した最寄りの SQL Job が待機する。
PostgreSQL 対応に持ち越せる整合性を定義するが、SQL dialect の移植は別変更とする。
Redis、同期 memoized 実行の suspend、worktree の移送、アプリ固有の checkpoint は対象外。
依存するジョブは同じ scheduler DB に存在することが必要。

## 現実装との差分

- `typedhandler_job_manager.go`: handler の出力を受けて Fail / Requeue / Success を選ぶ。
  現時点では JobPendingError 専用の waiting 遷移はない。
- `typedhandler_job.go`: `invoke` は handler の error を `marshalOutputSet` に渡す。
  JobPendingError も通常エラーとしてシリアライズされ得る。
- `typedhandler_job_utils.go`: JobPendingError は単一 JobID と HTTP 202 を表す。
- `typedhandler_job_sql.go`: queued=0 / leased=1 / done=2 / error=3。
  parentid / rootid は存在するが、待機依存の台帳はない。
- `typedhandler_job_lease.go`: Requeue は retry_count を増やし、Fail は実行行を削除する。
  どちらも子待ちの状態遷移には使えない。
- `job_queue.go`: facade は SQLite 専用。Runtime と handler registry を利用しない。

前の議論にあった「pending を返せば suspend できる」は、ここでは制御を呼び出し元へ返せるという意味に限定する。
永続 waiting と再開保証は今回新設する。

## 既存 Wait の再利用

`callSQLStrategy.Wait` は TimeWheel から Result を定期的に読み、呼び出し元を
channel でブロックする。`GenericFunction.Go` はこの Wait の後に Call をやり直し、
Future を解決する。`Future.Await` はそのメモリ内 Future を待つ。
既に「子を待って結果を使う」呼び出し方は存在するため、通常の同期的な待機にはこれを使える。

ただし親 handler 内で Await すると、親の実行枠と heartbeat を保持したままになる。
親が全実行枠を占有して子の実行枠が無い場合は進行できず、プロセス停止で待機も失われる。
今回必要な「親を終了して DB に待機を残し、別 worker でも再実行する」遷移は含まれない。
既存 Wait を廃止せず、結果参照・終端判定を共通化し、その下に永続依存管理を追加する。
Go / Await 自体の挙動は変更しない。

`jobManager.WaitForJob` は CLI 等から root と子孫全体の完了をポーリングする仕組み。
実行中の親自身も件数に含まれるので、親内部からそのまま呼ぶと自分の完了まで待ってしまう。
waiting の追加時は、この既存関数の完了条件にも waiting を未完了として含める。

Await / AwaitAll / WaitForChildren は追加しない。
単一の pending はそのまま返し、複数 pending は標準の `errors.Join` で表現する。
永続待機したい Job は Go / Future.Await でブロックせず、Call の pending を返す。

## 基本契約

1. 「全ての子」は、今回の handler が pending として返した待機対象の集合を指す。
   parentid が一致する全行を検索して推測しない。共有された子や、待たない dispatch を区別する。
2. 子の done と error の両方を完了とする。retry 中の queued / leased、子自身の waiting は未完了。
   親は再実行時に子の結果・エラーを読み、継続、代替処理、親の失敗などを決める。
3. 途中の子の完了では親を実行しない。全件終端になった時だけ waiting → queued を行う。
4. 子待ちと再開は retry_count を増やさない。障害による lease 回収・明示 retry は既存の意味を維持する。
5. 親が waiting の間は lease、worker 実行枠、実行時の資源 capacity を保持しない。
   アプリ固有の workspace 予約は別管理であり、ここでは解放しない。
6. 同じ待機区間につき waiting → queued は一度だけ。ただし実行自体は lease 回収により at-least-once。
   外部副作用の exactly-once は保証しない。
7. 再開した親は新しい lease token を取得する。以前の親 task による更新は拒否する。

## 公開 API

`ResumeOnChildren` などの opt-in は追加しない。
全 SQL Job で、返却 error が pending のみなら自動的に waiting に移す。
pending を捕捉して nil や通常エラーを返した場合は待機しない。

| 返却した場所 | 動作 |
| --- | --- |
| lease を持つ SQL Job | その Job を待機させ、全子の終端後に先頭から再実行 |
| SQL Job 内の通常関数 | error を伝播するだけ。最寄りの SQL Job が再実行単位 |
| HTTP / CLI からの dispatch | 受付済みを返す。HTTP は 202。呼び出し元自体は再実行しない |
| 同期 memoized / dedupe の直接実行 | 今回は永続再開対象外。pending は上位へ伝播 |
| Redis Job | 今回は永続再開対象外。SQL の待機動作を暗黙に適用しない |

HTTP へ返す JobID は受付済みの親自身の ID とし、内部で待つ子の ID に置き換えない。
関数を独立して再実行したい場合は、実行 ID・入力・結果を持つ SQL Job として投入する。

単一の子は既存の書き方を使う。

```go
result, err := Child.Call(r, input)
if err != nil {
    return Output{}, err // JobPendingError なら子を待機対象として suspend
}
```

複数の子は、全てを dispatch した後で error を集約する。
新しい helper は使わず、標準の `errors.Join` を使う。

```go
a, errA := ChildA.Call(r, inputA)
b, errB := ChildB.Call(r, inputB)
if err := errors.Join(errA, errB); err != nil {
    return Output{}, err
}
return combine(a, b), nil
```

- 全て nil なら通常完了。pending だけなら、内部で JobID の重複を除き待機する。
- pending 以外のエラーが含まれる場合は通常エラーを返し、suspend しない。
  既に投入済みの子を自動キャンセルしない。
- errors.Join 自体は DB 更新も待機も行わない。handler の返却が待機集合を確定する。
- `%w` のラップを認識する。複数エラーは Unwrap() []error の全枝を調べる。
  単一の errors.As で最初の pending だけを取り出す実装にはしない。
- 通常エラーと pending が混在した戻り値も通常エラーを優先する。
- 通常失敗を保存する際は pending の制御部分を除き、通常エラーとその文脈を保持する。
- MarkAbort / MarkRequeue と pending の併用は制御競合エラーにする。
- marshal 前に分類し、pending を通常の結果キャッシュへ保存しない。

async も親・子になれる。現在の完了時に実行行を削除する動作を変更し、終端状態・結果・失敗を永続化する。
再開した親が依存登録済みの子を Call する時は Async / Cache 設定にかかわらず確定結果を返す。
通常の async 呼び出しのキャッシュ契約とは区別し、結果参照の ACL / KeyScope 検査は維持する。
ジョブ投入時に実行種別と結果保持方針を DB に記録し、待機登録時に検証する。
standalone SQLQueue も永続結果を残すので対応可能とする。

初期版では依存対象の子の CacheExpire=0 を必須とする。
TTL 付きの子を返した場合は依存指定エラーとし、通常失敗保存や無期限 waiting に黙って移さない。
これは親の有効化設定ではなく、子の結果を固定するための初期制約。
TTL / refresh 対応は execution generation を導入する拡張とする。

### 新設 API: SQLQueue.Suspend

standalone には以下を追加する。実装は Runtime 版と同じ内部処理を呼ぶ。

```go
func (q *SQLQueue) Suspend(ctx context.Context, task JobTask, children ...string) error
```

task の queue 所属確認・lease 検証を Complete と同様に行う。
空集合は呼び出しミスとして拒否する。全件が既に終端なら即 queued に戻す。
別 handler の子を許可するが同一 DB 内に限定する。
既存の JobTask interface は拡張せず、必要な内部 capability を別 interface で扱う。

### 既存 API 拡張: SQLQueue.Complete

```go
// シグネチャは維持する。
func (q *SQLQueue) Complete(ctx context.Context, task JobTask, output any, failure error) error
```

failure が pending のみなら output を破棄して自動 Suspend する。
通常失敗・nil は従来通り永続結果にする。DB / lease エラーは戻り値で返す。
自動 Suspend 成功時の戻り値は nil（親の最終完了ではなく今回の実行の確定を意味する）。
これにより独自 worker も返却 error を加工せずに渡せる。

```go
output, handlerErr := execute(ctx, task)
return queue.Complete(ctx, task, output, handlerErr)
```

### 新設 API: 待機状態の参照

```go
type JobDependency struct {
    JobID  string `json:"jobid"`
    Status string `json:"status"` // queued / leased / waiting / done / error
}

type JobWaitInfo struct {
    JobID      string          `json:"jobid"`
    Status     string          `json:"status"` // 親の現在の状態
    Generation int64           `json:"generation"`
    Children   []JobDependency `json:"children"`
}

func (q *SQLQueue) Dependencies(ctx context.Context, key string) (JobWaitInfo, error)

// 既存 JobStore interface に追加する（他の既存メソッドは省略）。
type JobStore interface {
    Dependencies(ctx context.Context, key string) (JobWaitInfo, error)
}
```

現在の generation の待機集合と状態を一貫した DB snapshot で返す。
親が queued / leased に戻った後も現在の集合を表示する。未登録・親終端後は空配列。
過去の pin を現在の待機集合として返さない。親が存在しなければ ErrJobNotFound。
JobStore 版は既存と同じ信頼された管理 API であり、直接エンドユーザーに公開しない。
interface 拡張により外部の JobStore 実装にも対応が必要となる。

### 新設 API: エラー

```go
var ErrJobDependencyInvalid error // 空集合・空 ID・不存在・自己依存・非対応の子
var ErrJobDependencyCycle   error // 循環を作る依存
var ErrJobDependencyPinned  error // 結果保持中の子の refresh / delete
var ErrJobWaiting           error // waiting 親への非対応の管理操作
var ErrJobControlConflict   error // pending と MarkAbort / MarkRequeue の併用
```

errors.Is で判別可能にし、ラップした詳細には対象 JobID を含める。
所有権喪失は既存の ErrJobLeaseLost を使う。
JobChildrenPendingError、WaitForChildren、AwaitAll、ResumeOnChildren は新設しない。

## データモデル

既存 status 番号を維持し、waiting=4 を追加する。
親の executions 行に `wait_generation INTEGER NOT NULL DEFAULT 0` を追加する。
実行種別と結果保持方針を識別する永続属性も executions に追加する。
親の有効化フラグは設けない。
以下は論理スキーマであり、そのまま適用する migration SQL ではない。

```text
job_dependencies
  parent_key       TEXT NOT NULL
  wait_generation  INTEGER NOT NULL
  child_key        TEXT NOT NULL
  PRIMARY KEY(parent_key, wait_generation, child_key)
  INDEX(child_key)

job_dependency_lock
  id INTEGER PRIMARY KEY  // 初期値 1 の一行
```

依存は親がその待機区間を抜けても削除しない。
親が結果を読む前に子が refresh / delete されることを防ぐ pin として使う。
親が終端になった時にその親を起点とする依存を全て解放する。
親が最終失敗した場合も解放するが、単なる requeue / lease 回収では解放しない。

初期版では、pin のある子の CallRefresh / Recover / 管理 Requeue / Free と
TTL 削除・上書きを拒否する。親を継続できなくする管理操作を黙って成功させない。
再実行が必要な業務上の別 attempt は別 job key を使う。
依存用ジョブの完了結果は pin 登録前にも消えないよう、TTL 無しを必須にする。
これにより子の execution generation を導入せず、固定された一回の結果を待てる。
TTL / 同じ key の refresh を許可する拡張では、別途 execution generation が必要。

## トランザクションと競合制御

初期実装では依存関係に関わる更新を、DB 内の一行のロックで直列化する。
プロセス内の `c.mu` だけに依存しない。

- SQLite: トランザクションの最初に lock 行を UPDATE し、書き込みロックを取得する。
  deferred transaction で先に読み始めない。busy 時はトランザクション全体を bounded retry する。
- PostgreSQL 移植時: 同じ lock 行を SELECT FOR UPDATE する。READ COMMITTED を前提とし、
  ロック取得後に状態を読み直す。
- ロック順は常に dependency lock → executions / results / dependencies。
  ロックが必要な処理で先に execution 行を更新してはいけない。
- 対象は Suspend、依存対応ジョブの完了・最終失敗、依存の変更、refresh / 削除 / 管理操作。
  heartbeat と通常の claim はこのロックを取得しない。

これは初期実装の正しさを優先した選択であり、enqueue・完了・管理操作などの短い DB 更新が一列に並ぶ。
handler 実行中は保持しない。PostgreSQL で負荷測定し、必要なら別設計でロックを細分化する。
単に子の status を SELECT してから親を UPDATE するだけでは、完了通知の取りこぼしが起きる。

### 親の Suspend

1. handler を終了し、pending と対象集合を得る。DB ロックを handler 中に保持しない。
2. transaction 開始、dependency lock 取得。
3. 親の leased 状態、lease token、現在時点での有効期限を検証する。
   ロック待ち前に採った時刻で判定しない。
4. 子が存在し、依存対応可能で、親自身でないことを検証する。
   現在有効な依存グラフで循環も検出し、存在したら登録全体を拒否する。
   親子の作成履歴を表す parentid / rootid は判定に使わない。
5. wait_generation を増やし、今回の集合を重複無しで保存する。
6. 子の実行状態を読み直す。全件終端なら親を queued、それ以外は waiting にする。
7. 親の lease_token / leased_until / resource_started_at を NULL にする。
   queued の場合 run_at を現在時刻にする。input、key、priority、retry_count は維持する。
8. commit。worker の実行枠と heartbeat を終了する。

途中で検証に失敗すれば rollback。新しい専用エラーを呼び出し元へ返す。
Runtime worker では設定・依存エラーを親の最終 error として保存し、上位の親にも通知する。
DB 障害なら終端にせず既存の lease 回収へ委ねる。SQLQueue はエラーを呼び出し元に返す。

### 子の完了と親の起床

1. transaction 開始、dependency lock 取得。
2. 子の有効な lease token を検証し、done / error と結果を保存する。
3. この子への依存から、現在 waiting の親を抽出する。
4. 各親について現在の wait_generation の依存全件を確認する。
   未完了の子が無ければ `WHERE status=waiting AND wait_generation=?` で queued にする。
5. 子自身が親として保持していた依存 pin は、子の終端に伴い解放する。
6. commit。

子が先に完了した場合、後から来た Suspend が全件終端を確認して親を queued にする。
親の登録が先なら、子の完了処理が waiting の親を queued にする。
同時に最後の複数の子が完了しても、ロックと条件付き UPDATE により遷移は一度だけ。
古い待機区間の子が後で完了しても、現在の generation の条件を満たすまで親は起きない。

完了通知はメモリ内 callback や PostgreSQL NOTIFY に依存させない。
commit 後にプロセスが停止しても queued 行が残る。通常の dequeue が親を取得する。
したがって子の結果をポーリングする親は不要になるが、worker の dequeue ポーリングは残る。
LISTEN/NOTIFY による worker の即時起床は後から追加できる最適化とする。

## エラー、回収、結果の扱い

- reaper が子を retry 可能な queued に戻す時は親を起こさない。
- reaper が retry 上限で子を error にする時も、同じ完了処理で親を起こす。
  現実装は executions に error を書くだけなので、永続結果を読む経路でも
  同じ最終失敗を得られるよう結果を保存する。結果欠落を pending と扱わない。
- waiting は期限切れ lease 回収の対象にしない。wait timeout は初期版には設けない。
  全子が未実行のままなら待ち続けるため、管理表示で待機対象を確認できるようにする。
- waiting の親を管理 Free / Requeue / Recover する操作は初期版では拒否する。
  手動解除・キャンセルと子の処遇は別 API として設計する。
- resume 時も identity 復元、Reauthorize、ACL 検査を通常のジョブ実行と同様に行う。
  再認可の拒否を含め、依存対応ジョブの確定失敗は行の削除ではなく永続 error にする。
- 親が終端した後、依存解除で子を自動削除・キャンセルしない。
- 親の Runtime から依存を指定する場合、同じ実行中の Call で解決された JobID であることを確認する。
  ID を知っているだけで任意の別ユーザーのジョブを依存にできる仕様にしない。
  ジョブの結果取得自体の認可も従来通り行う。SQLQueue は既存契約通り信頼されたアプリ API。

## 再実行による結果の再利用

再実行のたびに同じ子の job key が得られる入力・IdempotencyKey・KeyScope を用いる。
親の前半の副作用も再実行されるので、handler は子の dispatch または冪等な処理で構成する。
同じ子を意図的にやり直す場合は input の revision / attempt を変え、別 key にする。
アプリ全体を自動で checkpoint 化するものではない。

再開した親では、固定した子の終端結果を成功・失敗とも再利用する。
確定した実行結果は executions の output / error から取得し、過去の成功キャッシュを保持する
executions_results のスナップショットとは区別する。これにより refresh 中も以前の成功を読める
CallCache の契約を維持しながら、親は依存先の今回の最終失敗を取得できる。
キャッシュの version upgrade / refresh によって別実行へ暗黙に切り替えてはいけない。
pin 中の version 不一致は明示エラーにする。handler の更新を跨ぐ入力互換性は従来の upgrade 契約に従う。

親自身が子の立場でも同じ方式を適用する。
孫が終わる → 子が再実行 → 子が終端 → 親が再実行、という順で処理する。
循環検査には current generation の waiting 辺を使い、結果保持のため残した過去の pin は含めない。
循環を追加しようとした親は最終 error になり、それを待っている親を解放する。

## 実装箇所

1. `typedhandler_job_utils.go`: error tree の分類、pending ID の集約、専用エラー。
2. `typedhandler_job.go` / `typedhandler_job_sql_init.go`: 依存対象の検証、
   pending を marshal 前に捕捉する内部 invocation outcome。
   Runtime ごとの実行フレームで対象を保持し、ネストした通常 Call と混線させない。
3. `typedhandler_job_manager.go`: 全 SQL Job で待機分岐を通常の結果保存より先に評価。
   非対応 backend で黙って通常エラーとして保存しない。
4. 新規 `typedhandler_job_dependencies.go`: migration、ロック、Suspend、完了時の起床、pin 検査、循環検査。
5. `typedhandler_job_sql.go` / `typedhandler_job_lease.go`: 終端処理を共通化し、
   reaper の最終失敗にも適用。削除・refresh・管理更新も pin 契約を守る。
6. `job_queue.go`: Suspend / Dependencies facade、Complete の pending 自動処理、
   Recover の waiting / pin 拒否。
7. `typedhandler_job_store.go`: waiting の一覧・件数・依存 ID を参照可能にする。
   statusSize、status 文字列表、管理画面・CLI の状態フィルタも更新する。

parentid は現 manager が実行用 meta で自分の key に上書きしているため、
作成履歴としての意味も別途確認する。今回の再開判定はこの値に依存させない。

## 移行と検証

既存 status 番号と既存 job key は維持する。
pending を通常失敗として保存していた SQL Job は自動待機へ動作が変わる。
async の終端結果保持と JobStore interface 拡張もリリース時に明記する。
既存 DB で削除済みの async 結果は復元できず、後から依存対象にはできない。
schema は追加 migration とし、migration 無効時に不足があれば明示エラーにする。
waiting を理解しない旧バイナリとの混在実行はサポートしない。

検証対象は以下。job_dependencies_test.go は実 SQLite DB、複数接続、開始 barrier、
書き込み失敗を注入する trigger を使い、依存登録・完了の原子性を確認する。
Runtime テストは実行枠１つで親・子・孫を実行し、非公開関数の Call と結果再利用を確認する。

- 単一子、複数子、一部完了、全件が登録前に完了、共有子を待つ複数親。
- pending と通常エラーの混在、ラップ、重複、空集合、未知 ID、自己依存、循環。
- 最後の子の同時完了、Suspend と子完了の両順序、別接続・別 queue インスタンス。
- 待機・完了の commit 前後の停止、worker 再起動後の再開、DB 障害時 rollback。
- 古い親・子の lease token による suspend / 完了の拒否。
- 子 retry 中は親を起こさず、reaper の最終失敗では親を起こし、失敗結果を取得できること。
- 待機と再開で retry_count が増えず、worker slot と実行資源が解放されること。
- 待機区間が変わった後の古い通知、孫までの依存。
- pin 中の管理操作・refresh の拒否、親終端後の解放、認可と KeyScope の維持。
- opt-in 無しの自動待機、通常関数を介した伝播、pending の捕捉、HTTP 202 と親 ID の維持。
- async の結果保持と再利用、Complete の自動 suspend と明示 Suspend の同値性。
- TTL 付き子の明示拒否、制御競合、Dependencies の snapshot と errors.Is 判定。
- 既存 Wait / Go / Future.Await の維持、CLI の waiting 件数と終了条件。

PostgreSQL 移植時は同じ試験を複数プロセスでも行う。
SQLite テストの成功だけで分散実行可能と判断しない。

## 実装の利用先

通常のアプリでは HTTP 非公開の内部関数に JobMode: "dispatch" を設定し、Call から利用する。
Path を空にして関数を登録し、InitializeFunctions で HTTP listener 無しでも起動できる。
親子の再開に SQLQueue を介在させる必要はない。

SQLQueue は既存の独自 worker loop へ scheduler だけ組み込むための入口として残す。
Runtime と SQLQueue は同じ suspend / terminal / dependency 処理を共有する。
worker アプリ自身の Job 化、worktree 所有権、PostgreSQL 方言への移植は今回変更していない。

```sh
go test ./... -count=1
go test -race . -run 'TestJobDependencies|TestSQLQueue|TestWorker|TestResource|TestManaged' -count=1
go vet ./...
```
