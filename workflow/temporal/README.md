# Temporal Workflow Test (Ruby)

Temporal을 사용한 워크플로우 오케스트레이션 테스트 환경입니다. Ruby로 구현되었습니다.

## 개요

Temporal은 복잡한 워크플로우를 관리하고 오케스트레이션하는 플랫폼입니다. 이 프로젝트는 Temporal Ruby SDK를 사용하여 주문 처리 워크플로우를 구현한 샘플 애플리케이션입니다.

## 구성 요소

- **Temporal Server**: 워크플로우 엔진
- **Temporal UI**: 워크플로우 모니터링 웹 인터페이스 (http://localhost:8080)
- **PostgreSQL**: 메타데이터 저장소
- **Worker**: 워크플로우와 액티비티를 실행하는 워커 프로세스
- **Starter**: 워크플로우를 시작하는 클라이언트 애플리케이션

## 워크플로우 설명

샘플 주문 처리 워크플로우는 다음 단계로 구성됩니다:

1. **주문 검증** (validate_order): 주문 정보 유효성 확인
2. **결제 처리** (process_payment): 결제 프로세스 실행
3. **배송 처리** (ship_order): 상품 배송 시작
4. **알림 발송** (send_notification): 고객에게 완료 알림 전송

각 단계는 독립적인 Activity로 구현되어 있어, 실패 시 재시도가 가능하고 각 단계의 실행 상태를 추적할 수 있습니다.

## 사전 요구사항

- Docker & Docker Compose
- Ruby 3.0 이상
- Bundler

## 설치 및 실행

### 1. Temporal 서버 시작

```bash
docker-compose up -d
```

서비스 확인:
```bash
docker-compose ps
```

서비스가 준비될 때까지 약 30초 정도 기다립니다.

### 2. Ruby 의존성 설치

```bash
bundle install
```

### 3. Worker 실행

Worker는 워크플로우와 액티비티를 실행하는 프로세스입니다.

```bash
ruby worker.rb
```

출력 예시:
```
Worker started, listening on order-queue...
Press Ctrl+C to stop
```

### 4. 워크플로우 시작 (새 터미널에서)

```bash
ruby starter.rb
```

출력 예시:
```
Starting workflows...
Started workflow: WorkflowID=order-workflow-1, RunID=..., OrderID=ORDER-1
Started workflow: WorkflowID=order-workflow-2, RunID=..., OrderID=ORDER-2
Started workflow: WorkflowID=order-workflow-3, RunID=..., OrderID=ORDER-3
Started workflow: WorkflowID=order-workflow-4, RunID=..., OrderID=ORDER-4
Started workflow: WorkflowID=order-workflow-5, RunID=..., OrderID=ORDER-5

All workflows started successfully!
Visit http://localhost:8080 to view the Temporal UI
```

## 모니터링

### Temporal Web UI

브라우저에서 http://localhost:8080 접속

워크플로우 실행 상태, 히스토리, 메트릭 등을 확인할 수 있습니다.

### CLI를 통한 워크플로우 조회

```bash
# Temporal CLI 사용
docker exec -it temporal-admin-tools tctl workflow list

# 특정 워크플로우 상세 정보
docker exec -it temporal-admin-tools tctl workflow describe -w order-workflow-1

# 워크플로우 실행 기록
docker exec -it temporal-admin-tools tctl workflow show -w order-workflow-1
```

## 프로젝트 구조

```
temporal/
├── docker-compose.yml      # Temporal 서버 구성
├── Gemfile                 # Ruby 의존성
├── workflow.rb             # 워크플로우 정의
├── activities.rb           # 액티비티 구현
├── worker.rb               # 워커 애플리케이션
├── starter.rb              # 워크플로우 시작 애플리케이션
├── .gitignore
└── README.md
```

## 주요 개념

### Workflow (워크플로우)
- 비즈니스 로직의 오케스트레이션을 정의
- 여러 Activity를 순차적 또는 병렬로 실행
- 상태가 자동으로 저장되어 장애 복구 가능
- Ruby에서는 `Temporalio::Workflow`를 extend하여 구현

### Activity (액티비티)
- 실제 작업을 수행하는 단위
- 외부 API 호출, 데이터베이스 작업 등
- 재시도 정책 적용 가능
- Ruby에서는 일반 메소드로 구현

### Worker (워커)
- Workflow와 Activity를 실행하는 프로세스
- Task Queue를 폴링하여 작업 수행

### Task Queue (태스크 큐)
- Worker와 Temporal Server 간 작업 분배
- 이 예제에서는 "order-queue" 사용

## Temporal의 장점

1. **내구성**: 워크플로우 상태가 자동으로 저장되어 서버 재시작 후에도 복구 가능
2. **재시도**: Activity 실패 시 자동 재시도
3. **타임아웃**: 각 단계별 타임아웃 설정 가능
4. **가시성**: Web UI를 통한 실시간 모니터링
5. **버전 관리**: 워크플로우 코드 변경 시 이전 실행 중인 워크플로우에 영향 없음
6. **테스트 용이성**: 워크플로우와 액티비티를 독립적으로 테스트 가능

## 실행 예시

Worker 터미널에서 다음과 같은 로그를 볼 수 있습니다:

```
Worker started, listening on order-queue...
Press Ctrl+C to stop
INFO -- : Validating order: ORDER-1
INFO -- : Order validation completed: Order ORDER-1 is valid
INFO -- : Processing payment for order: ORDER-1
INFO -- : Payment processing completed: Payment processed for order ORDER-1
INFO -- : Shipping order: ORDER-1
INFO -- : Order shipping completed: Order ORDER-1 has been shipped
INFO -- : Sending notification for order: ORDER-1
INFO -- : Notification completed: Notification sent for order ORDER-1
```

## 정리

```bash
# Worker 프로세스 종료 (Ctrl+C)

# Temporal 서버 종료
docker-compose down

# 데이터까지 완전 삭제
docker-compose down -v
```

## 참고 자료

- [Temporal 공식 문서](https://docs.temporal.io/)
- [Temporal Ruby SDK](https://github.com/temporalio/sdk-ruby)
- [Temporal 샘플](https://github.com/temporalio/samples-ruby)

## 추가 실험

### 다양한 워크플로우 패턴 테스트

workflow.rb를 수정하여 다음과 같은 패턴을 테스트해볼 수 있습니다:

1. **병렬 실행**: 여러 Activity를 동시에 실행
```ruby
futures = [
  Temporalio::Workflow.execute_activity_async(...),
  Temporalio::Workflow.execute_activity_async(...)
]
results = futures.map(&:result)
```

2. **조건부 실행**: 워크플로우 내 조건문 사용
```ruby
if validation_result.include?("valid")
  # 다음 단계 실행
end
```

3. **타이머**: 특정 시간 대기
```ruby
Temporalio::Workflow.sleep(60) # 60초 대기
```

4. **재시도 정책**: Activity별 재시도 설정
```ruby
activity_options = {
  start_to_close_timeout: 10,
  retry_policy: {
    maximum_attempts: 3,
    initial_interval: 1,
    maximum_interval: 10
  }
}
```

### 장애 복구 테스트

1. **Worker 종료 후 재시작**: Worker를 Ctrl+C로 종료하고 다시 시작해도 진행 중이던 워크플로우가 이어서 실행됩니다.

2. **Activity 실패 시나리오**: activities.rb에서 의도적으로 에러를 발생시켜 재시도 동작을 확인할 수 있습니다.
```ruby
def self.process_payment(order_id)
  raise "Payment gateway error" # 테스트용
end
```

3. **타임아웃 테스트**: sleep 시간을 늘려 타임아웃 동작을 확인할 수 있습니다.

## 문제 해결

### Worker 연결 실패
- Temporal 서버가 완전히 시작될 때까지 30초 정도 기다려주세요
- `docker-compose ps`로 모든 서비스가 healthy 상태인지 확인하세요

### Gem 설치 오류
- Ruby 3.0 이상이 설치되어 있는지 확인하세요
- `bundle update`를 실행해보세요

### 포트 충돌
- 8080, 7233, 5432 포트가 이미 사용 중인지 확인하세요
- docker-compose.yml에서 포트 번호를 변경할 수 있습니다
