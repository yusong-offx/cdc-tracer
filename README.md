# CDC trace

이 저장소는 Debezium PostgreSQL CDC (Change Data Capture) 커넥터를 Apache Pulsar와 함께 사용하여 PostgreSQL 데이터베이스의 변경 사항을 실시간으로 추적하는 예제를 제공합니다.

## 명령어 예시

pulsar client consume 명령어:
```bash
pulsar-client consume -s "sub-users" public/default/postgres-cdc-topic -n 0
```

pulsar-admin source localrun 명령어:
```bash
pulsar-admin sources localrun --source-config-file /pulsar/connectors/debezium-postgres-cdc-config.yaml
```

**pulsar-io-debezium-postgres-[version].nar 파일을 다운아 올바른 위치에 배치해야 합니다.

## 아키텍처

```mermaid
graph TB
  subgraph PostgreSQL
    WAL[WAL Log]
  end
  subgraph "Apache Pulsar"
    Debezium[Debezium Connector<br/>Pulsar IO Built-in]
  end
  WAL -.->|Replication Protocol| Debezium
  Debezium --> Topic[Pulsar Topic]
  Topic --> Client[Consumer Client]
```

## PostgreSQL WAL (Write-Ahead Logging) 개요

### WAL이란?

WAL(Write-Ahead Logging)은 PostgreSQL의 핵심 메커니즘으로, 데이터 무결성을 보장하고 크래시 복구를 가능하게 합니다. 모든 데이터 변경 사항은 실제 데이터 페이지에 기록되기 전에 먼저 WAL에 기록됩니다.

### WAL의 주요 기능

1. **데이터 무결성 보장**: 트랜잭션 커밋 시 WAL에 먼저 기록되므로 시스템 장애 시에도 데이터 복구 가능
2. **복제(Replication)**: 물리적 복제 및 논리적 복제의 기반
3. **Change Data Capture (CDC)**: Debezium과 같은 CDC 도구가 데이터 변경을 추적하는 데 사용

## PostgreSQL CDC 설정 요구사항

### 필수 PostgreSQL 설정

CDC를 사용하기 위해서는 PostgreSQL에 다음 설정이 필요합니다:

```sql
-- postgresql.conf 또는 Docker 환경변수로 설정
wal_level = logical                 -- CDC를 위한 논리적 복제 활성화
max_replication_slots = 5           -- 복제 슬롯 최대 개수
max_wal_senders = 5                 -- WAL 송신자 프로세스 최대 개수
```

**설정 설명:**

- `wal_level = logical`: 논리적 디코딩을 활성화하여 행 수준의 변경 사항을 추적
  - `minimal`: 크래시 복구에 필요한 최소 정보만 기록
  - `replica`: 물리적 복제에 필요한 정보 기록
  - `logical`: 논리적 복제 및 CDC에 필요한 정보 기록 (가장 많은 정보)
  
- `max_replication_slots`: 복제 슬롯의 최대 개수를 설정
  - Debezium 커넥터는 각각 하나의 복제 슬롯을 생성
  - CDC 커넥터 개수 + 여유분을 고려하여 설정
  
- `max_wal_senders`: 동시에 실행 가능한 WAL 송신 프로세스 수
  - 각 복제 연결은 하나의 WAL 송신 프로세스 필요
  - 복제 슬롯 수와 동일하거나 더 크게 설정 권장

### 사용자 권한 설정

CDC 사용자는 복제 권한이 필요합니다:

```sql
-- 사용자 생성 및 권한 부여
CREATE USER cdc_user WITH REPLICATION PASSWORD 'secure_password';

-- 데이터베이스 및 테이블 접근 권한
GRANT CONNECT ON DATABASE production_db TO cdc_user;
GRANT USAGE ON SCHEMA public TO cdc_user;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO cdc_user;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO cdc_user;
```

## WAL 관련 주의사항 및 모니터링

### 1. 디스크 공간 관리 ⚠️ **가장 중요**

**핵심 원인:**

PostgreSQL은 **복제 슬롯(Replication Slot)이 아직 읽지 않은 WAL 파일을 절대 삭제하지 않습니다**. 이것이 WAL이 무한정 증가하는 근본 원인입니다.

**WAL이 정리되지 않는 메커니즘:**

1. **정상 동작 시**: PostgreSQL은 트랜잭션을 계속 처리하며 WAL 파일을 생성합니다 (보통 16MB씩)
2. **복제 슬롯의 역할**: 각 복제 슬롯은 마지막으로 읽은 WAL 위치(`restart_lsn`)를 추적합니다
3. **WAL 보존 정책**: PostgreSQL은 **모든 활성 복제 슬롯 중 가장 오래된 `restart_lsn` 이후의 WAL을 모두 보존**합니다
4. **문제 발생**: 복제 슬롯이 WAL을 읽지 않으면 (`active = false` 또는 처리 지연):
   - `restart_lsn`이 업데이트되지 않음
   - PostgreSQL은 해당 위치 이후의 모든 WAL을 계속 보존
   - 새로운 트랜잭션이 발생할수록 WAL은 계속 누적
   - **결과: 디스크가 가득 차서 PostgreSQL이 중단될 수 있음** 💥

**복제가 동작하지 않는 주요 원인:**

1. **Debezium 커넥터 중단**
   - 커넥터 크래시, 재시작 실패
   - Pulsar 브로커 다운
   - 네트워크 단절

2. **커넥터는 실행 중이지만 처리가 느림**
   - 대량의 데이터 변경 (bulk insert/update)
   - 커넥터 리소스 부족 (CPU, 메모리)
   - Pulsar 토픽 처리 지연

3. **비활성 복제 슬롯 방치**
   - 커넥터 삭제 시 복제 슬롯을 함께 제거하지 않음
   - 테스트 후 정리하지 않은 슬롯

4. **설정 오류**
   - 잘못된 데이터베이스 연결 정보
   - 권한 부족
   - 방화벽 차단

**실제 시나리오 예시:**

```
시간    | 이벤트                           | WAL 상태
--------|----------------------------------|------------------
09:00   | Debezium 커넥터 정상 동작        | WAL: 500MB
10:00   | 커넥터 네트워크 단절             | WAL: 500MB (정리 중단)
11:00   | 트랜잭션 계속 발생               | WAL: 2GB ⚠️
12:00   | 여전히 단절 상태                 | WAL: 4GB ⚠️
13:00   | 대량 배치 작업 실행              | WAL: 15GB 💥
14:00   | 디스크 공간 부족 알림            | WAL: 20GB 💥
15:00   | PostgreSQL 쓰기 불가 상태        | 서비스 장애 🔥
```

**필수 모니터링 쿼리:**

```sql
-- 🚨 가장 중요: 복제 슬롯별 WAL 보유량 확인
SELECT 
    slot_name, 
    active,
    pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) as retained_wal_size,
    pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn) as retained_wal_bytes,
    restart_lsn,
    confirmed_flush_lsn,
    CASE 
        WHEN active THEN '✅ 정상'
        ELSE '🚨 비활성 - WAL 정리 안됨!'
    END as status
FROM pg_replication_slots
ORDER BY pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn) DESC;

-- WAL 디렉토리 총 크기
SELECT pg_size_pretty(pg_wal_directory_size()) as total_wal_size;

-- WAL 파일 개수
SELECT count(*) as wal_file_count 
FROM pg_ls_waldir();
```

**예상 출력 해석:**

```
slot_name              | active | retained_wal_size | status
-----------------------|--------|-------------------|------------------
debezium_slot          | f      | 15 GB             | 🚨 비활성 - 위험!
old_test_slot          | f      | 8 GB              | 🚨 비활성 - 위험!
active_replica_slot    | t      | 100 MB            | ✅ 정상
```

**즉각 대응 방안:**

1. **긴급 상황 (WAL > 10GB 또는 디스크 > 80%)**
   ```sql
   -- 비활성 슬롯 즉시 제거 (커넥터가 완전히 중단된 경우)
   SELECT pg_drop_replication_slot('slot_name');
   
   -- ⚠️ 주의: 슬롯 제거 시 해당 위치부터 데이터 손실 발생
   -- 커넥터 재시작 시 snapshot.mode='initial'로 전체 재동기화 필요
   ```

2. **예방적 설정 (PostgreSQL 13+)**
   ```sql
   -- postgresql.conf 또는 ALTER SYSTEM
   ALTER SYSTEM SET max_slot_wal_keep_size = '10GB';  -- 슬롯당 최대 WAL 보존
   SELECT pg_reload_conf();
   
   -- 이 설정을 초과하면 PostgreSQL이 자동으로 오래된 WAL 삭제
   -- 단, 복제 슬롯은 'lost' 상태가 되어 재동기화 필요
   ```

3. **정기 모니터링 알림 설정**
   - WAL 크기가 5GB 이상: ⚠️ 경고
   - WAL 크기가 10GB 이상: 🚨 위험
   - 비활성 슬롯 발견 시: 즉시 확인
   - `active = false`인 슬롯이 1시간 이상: 조치 필요

4. **자동화 스크립트 예시**
   ```bash
   #!/bin/bash
   # WAL 크기 확인 및 알림 (cron으로 5분마다 실행)
   
   WAL_SIZE=$(psql -At -c "SELECT pg_wal_directory_size() / 1024 / 1024 / 1024;")
   THRESHOLD=5  # GB
   
   if (( $(echo "$WAL_SIZE > $THRESHOLD" | bc -l) )); then
       echo "⚠️ WAL size is ${WAL_SIZE}GB - Check replication slots!"
       # 알림 전송 (Slack, email 등)
   fi
   ```

**복제 슬롯 안전 관리 원칙:**

- ✅ **DO**: 커넥터 시작 전 복제 슬롯 자동 생성 (`slot.name` 설정)
- ✅ **DO**: 커넥터 제거 시 복제 슬롯도 함께 제거
- ✅ **DO**: 정기적으로 비활성 슬롯 확인 및 정리
- ❌ **DON'T**: 테스트 슬롯을 production에 방치
- ❌ **DON'T**: 커넥터 없이 복제 슬롯만 생성
- ❌ **DON'T**: `max_slot_wal_keep_size` 미설정 (무제한 증가 위험)

### 2. 복제 지연 (Replication Lag)

**문제점:**
- 네트워크 지연, CDC 커넥터 처리 속도 문제로 복제 지연 발생 가능
- 지연이 누적되면 WAL 파일 증가와 데이터 실시간성 저하

**모니터링 쿼리:**

```sql
-- 복제 지연 바이트 확인
SELECT slot_name,
       pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn) as lag_bytes,
       pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)) as lag_size
FROM pg_replication_slots
WHERE active = true;
```

**대응 방안:**
- Debezium 커넥터의 `parallelism` 설정 조정
- 네트워크 대역폭 확인 및 개선
- 불필요한 테이블 제외: `table.include.list` 설정 최적화

### 3. 성능 영향

**문제점:**
- `wal_level = logical`은 더 많은 정보를 기록하므로 쓰기 성능에 영향
- 일반적으로 5-10% 정도의 오버헤드 발생

**대응 방안:**
- 충분한 I/O 성능을 가진 스토리지 사용 (SSD 권장)
- `wal_buffers` 설정 최적화 (일반적으로 16MB 권장)
- `checkpoint_completion_target` 조정 (0.9 권장)

### 4. 복제 슬롯 관리

**문제점:**
- 사용하지 않는 복제 슬롯이 남아있으면 WAL이 무한정 누적
- Debezium 커넥터가 비정상 종료되면 슬롯이 비활성 상태로 남음

**복제 슬롯 확인 및 제거:**

```sql
-- 비활성 슬롯 확인
SELECT slot_name, active, restart_lsn
FROM pg_replication_slots
WHERE active = false;

-- 슬롯 제거
SELECT pg_drop_replication_slot('debezium_slot_name');
```

**모범 사례:**
- 정기적으로 복제 슬롯 상태 모니터링
- Debezium 커넥터 제거 시 항상 복제 슬롯도 함께 제거
- 슬롯 이름 규칙을 정해서 관리 용이하게 함

### 5. 트랜잭션 크기 제한

**문제점:**
- 매우 큰 트랜잭션(bulk insert, update)은 WAL에 한 번에 많은 데이터를 기록
- CDC 커넥터가 큰 트랜잭션을 처리하는 데 시간이 걸릴 수 있음

**대응 방안:**
- 대용량 작업은 작은 배치로 나누어 처리
- `debezium.source.max.queue.size` 설정 조정
- `debezium.source.max.batch.size` 설정 조정

### 6. 스키마 변경 주의사항

**문제점:**
- DDL(스키마 변경)은 CDC 스트림에 영향을 줄 수 있음
- 컬럼 추가/삭제 시 Debezium이 이를 감지하고 처리해야 함

**모범 사례:**
- 스키마 변경 전에 CDC 커넥터 영향 검토
- `schema.history.internal` 설정을 통해 스키마 이력 관리
- 가능하면 하위 호환성을 유지하는 방식으로 스키마 변경 (컬럼 추가는 끝에, 삭제는 신중히)

## Debezium PostgreSQL 커넥터 주요 설정

```yaml
# 논리적 디코딩 플러그인 선택
plugin.name: "pgoutput"  # PostgreSQL 10+ 내장, 추천
# 또는 "decoderbufs", "wal2json" (별도 설치 필요)

# 스냅샷 모드
snapshot.mode: "initial"  
# - initial: 커넥터 첫 시작 시 전체 테이블 스냅샷
# - never: 스냅샷 없이 WAL 변경사항만 추적
# - exported: 일관성 있는 스냅샷 (트랜잭션 격리)

# 삭제 이벤트 처리
tombstones.on.delete: true  # 삭제 시 tombstone 이벤트 생성

# Heartbeat 설정 (연결 유지 및 모니터링)
heartbeat.interval.ms: 10000  # 10초마다 heartbeat 전송
```

## 모니터링 대시보드 예시

정기적으로 확인해야 할 메트릭:

1. **WAL 크기**: `pg_wal_directory_size()`
2. **복제 슬롯 상태**: `pg_replication_slots.active`
3. **복제 지연**: `pg_wal_lsn_diff()`
4. **디스크 사용률**: OS 레벨 모니터링
5. **Debezium 커넥터 상태**: Pulsar Admin API로 확인

```bash
# Pulsar 소스 커넥터 상태 확인
pulsar-admin sources status --name debezium-postgres-source
```

## 문제 해결 (Troubleshooting)

### WAL 디스크 공간 부족

```sql
-- 1. 복제 슬롯 확인
SELECT * FROM pg_replication_slots;

-- 2. 비활성 슬롯 제거
SELECT pg_drop_replication_slot('slot_name');

-- 3. WAL 파일 수동 정리 (신중히)
SELECT pg_switch_wal();
CHECKPOINT;
```

### CDC 커넥터 연결 실패

1. PostgreSQL 로그 확인: `/var/lib/postgresql/data/log/`
2. 사용자 권한 확인
3. `pg_hba.conf`에서 replication 접근 허용 확인
4. 방화벽 및 네트워크 설정 확인

### 데이터 누락 또는 중복

- `snapshot.mode` 설정 검토
- 트랜잭션 격리 수준 확인
- Debezium 오프셋 상태 확인
- 멱등성(idempotency) 고려한 컨슈머 설계

## 추가 자료

- [Debezium PostgreSQL Connector 공식 문서](https://debezium.io/documentation/reference/stable/connectors/postgresql.html)
- [PostgreSQL WAL 공식 문서](https://www.postgresql.org/docs/current/wal-intro.html)
- [PostgreSQL 논리적 복제](https://www.postgresql.org/docs/current/logical-replication.html)
- [참고 자료](https://blog.ex-em.com/1817)