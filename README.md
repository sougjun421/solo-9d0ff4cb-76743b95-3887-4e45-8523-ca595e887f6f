# 检定工位流水号发号系统

两个检定工位给样件贴流水号，**一个全局流水号只能发一次**。系统由 1 个发号中心
+ 2 个工位组成，三个进程各用**各自独立的 SQLite 数据库文件**，互不共享存储。

## 1. 角色与数据隔离

| 服务 | 数据库（独立文件） | 职责 |
| --- | --- | --- |
| 发号中心 | `center.db` | 维护全局连续序列、按号段（默认每段 10 个连续号）授权给工位、接收并再分配归还尾段、汇总各工位已发号码 |
| 工位 A | `station_a.db` | 本地持有号段并发具体流水号、断网用余号、交班归还尾段、记录待确认外呼 |
| 工位 B | `station_b.db` | 同工位 A |

中心**只发号段、不发单个号码**；单个流水号永远由工位在本地发出。

## 2. 关键机制如何满足需求

- **连续号段、一码一发**：中心用 `meta.next_fresh_start` 在 `BEGIN IMMEDIATE`
  事务里推进序列；工位本地 `serial_issues.serial_no` 为主键，中心汇总表
  `issued_numbers.serial_no` 也是全局主键，重复上报会被去重并计数。
- **在线领段、断网用余号、用完即停**：在线且本地无活动号段时自动向中心领段；
  断网后只能消耗 `status='active'` 的本地余号，余号耗尽再发号返回
  `409 ... issuing stopped`，绝不向中心要号。
- **交班归还尾段（先停发、后联网）**：工位点"归还未用尾段"时，先在本地事务里把
  当前号段置为 `return_pending` 并把尾段写入 `pending_calls`，**之后才**发网络请求。
  从这一刻起尾段号码在工位侧永远不可再发。
- **已发号码不能被收回**：中心归还接口校验尾段必须是授权区间的后缀，并查
  `issued_numbers`，若尾段覆盖任一已发号码则返回 `409` 拒绝。正常流程下工位尾段
  起点就是本地 `next_no`，天然不含已发号。
- **丢回执幂等**：中心可开启"丢回执"故障——归还已提交入库，却返回 502。工位把该
  调用保留在 `pending_calls`，复联后用**同一个 request_id 重试**；中心
  `return_requests` 命中原请求，直接回原始结果，不会产生第二条池记录。
- **尾段不会二次入池**：回收池每行只有 `available → allocated` 一次；对同一授权号
  的第二次归还走 `rejected_double_return`，并把相关池行置为 `quarantined`。
- **离线重启不丢状态**：待确认归还落在工位磁盘，进程重启后号段仍是
  `return_pending`、尾段继续停发，复联重试仍返回原归还结果。
- **并发安全**：中心所有写操作走 SQLite `BEGIN IMMEDIATE` 串行化，并发领号段不会
  重叠；工位发号在本地事务里取号并推进 `next_no`。

## 3. 网页与模拟操作

启动后浏览器访问（Docker 端口映射）：

- 发号中心：<http://localhost:8080/>
- 工位 A：<http://localhost:8081/>
- 工位 B：<http://localhost:8082/>

工位页按钮：**贴一个流水号 / 向中心领号段 / 交班归还未用尾段 / 复联重试 /
模拟断网 / 恢复联网**，并展示本地号段、待确认外呼和已发号码（含同步状态）。
中心页可开关"模拟中心丢回执"，并展示授权台账、回收池、归还请求台账、汇总已发号码，
还会代理显示两个工位的在线状态与已发号码（不可达即标注离线）。

## 4. 用 Docker Compose 启动

```bash
docker compose up --build
# 中心 8080，工位A 8081，工位B 8082；三个独立命名卷持久化各自的 SQLite
```

数据卷：`center-data`、`station-a-data`、`station-b-data`，分别挂到容器 `/data`。
号段大小可用中心环境变量 `SEGMENT_SIZE` 调整。

## 5. 不用容器的本地运行方式

```bash
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
# 终端1：中心
CENTER_DB=./data/center.db SEGMENT_SIZE=10 PORT=9100 \
  STATION_A_URL=http://127.0.0.1:9101 STATION_B_URL=http://127.0.0.1:9102 \
  python app/center_app.py
# 终端2：工位A
STATION_ID=A STATION_DB=./data/station_a.db CENTER_URL=http://127.0.0.1:9100 \
  PORT=9101 python app/station_app.py
# 终端3：工位B
STATION_ID=B STATION_DB=./data/station_b.db CENTER_URL=http://127.0.0.1:9100 \
  PORT=9102 python app/station_app.py
```

## 6. 端到端实测

```bash
.venv/bin/python -I tests/e2e_test.py
```

测试会真实拉起三个 Flask 进程、三个独立 SQLite，覆盖：在线连续发号、断网发号与
硬停止、离线归还挂起、丢回执幂等重试、回收尾段再分配且不二次入池、拒绝收回已发号、
离线重启持久化、8 路并发领号不重叠、两工位号码全局唯一，以及三个网页可渲染。
当前结果：**30 / 30 通过**。

## 7. 已知边界（如实说明）

- 中心只掌握号段与工位**上报**的已发号码；"已发号码不得收回"的中心侧校验依赖工位
  `/sync` 上报。工位自身的尾段起点由本地 `next_no` 保证不含已发号，这是主防线，
  中心校验是纵深防御。
- 本环境未安装 Docker，Compose 文件已做 YAML 与配置校验，但未实际
  `docker compose up` 跑过；端到端行为用等价的本地三进程方式实测通过。
