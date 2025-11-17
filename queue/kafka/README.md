# Kafka with KRaft Mode + Ruby Client

Apache Kafka를 최신 KRaft 모드로 구축하고 Ruby 클라이언트로 메시지를 produce/consume하는 테스트 애플리케이션입니다.

## 특징

- **KRaft 모드**: ZooKeeper 없이 Kafka 단독으로 실행 (최신 트렌드)
- **Docker Compose**: 간편한 컨테이너 기반 배포
- **Ruby Client**: rdkafka 라이브러리를 사용한 Producer/Consumer 구현
- **Kafka UI 대시보드**: 웹 UI로 토픽, 메시지, 컨슈머 그룹 모니터링

## 사전 요구사항

- Docker & Docker Compose
- Ruby (2.7 이상 권장)
- Bundler

## 설치 및 실행

### 1. Ruby 의존성 설치

```bash
bundle install
```

### 2. Kafka 시작 (KRaft 모드)

```bash
docker-compose up -d
```

Kafka가 정상적으로 시작되었는지 확인:

```bash
docker-compose ps
docker-compose logs -f kafka
```

### 3. Consumer 실행

먼저 터미널 창에서 Consumer를 실행하여 메시지를 대기시킵니다:

```bash
ruby consumer.rb
```

Consumer는 `test-topic` 토픽을 구독하고 메시지를 기다립니다.

### 4. Producer 실행

다른 터미널 창에서 Producer를 실행하여 메시지를 전송합니다:

```bash
ruby producer.rb
```

Producer는 여러 테스트 메시지를 `test-topic`으로 전송합니다.

### 5. Kafka UI 대시보드 접속

브라우저에서 다음 주소로 접속:

```
http://localhost:8080
```

Kafka UI에서 다음을 확인할 수 있습니다:
- **Topics**: 토픽 목록 및 상세 정보
- **Messages**: 각 토픽의 메시지 내용 조회
- **Consumers**: 컨슈머 그룹 및 오프셋 정보
- **Brokers**: Kafka 브로커 상태

## 성능 벤치마크

`benchmark.rb`를 사용하여 Kafka의 produce/consume 속도를 측정할 수 있습니다.

### 기본 실행 (1000개 메시지)

```bash
bundle exec ruby benchmark.rb
```

### 메시지 수 조정

```bash
MESSAGE_COUNT=10000 bundle exec ruby benchmark.rb
```

### 메시지 크기 조정

```bash
MESSAGE_SIZE=1024 bundle exec ruby benchmark.rb
```

### 벤치마크 측정 항목

- **Producer Throughput**: 초당 전송 메시지 수
- **Consumer Throughput**: 초당 수신 메시지 수
- **Producer Latency**: 메시지당 전송 시간
- **End-to-End Latency**: 메시지 생성부터 소비까지 걸리는 시간
  - Average, Min, Max, P50, P95, P99

## 파일 구조

```
.
├── docker-compose.yml    # Kafka KRaft 모드 설정
├── Gemfile              # Ruby 의존성
├── producer.rb          # 메시지 생성 및 전송
├── consumer.rb          # 메시지 수신 및 처리
├── benchmark.rb         # 성능 벤치마크 스크립트
└── README.md            # 이 파일
```

## Producer 상세

`producer.rb`는 다음 기능을 제공합니다:

- Kafka 브로커 연결 (localhost:9092)
- JSON 형식의 메시지 생성
- 타임스탬프와 메타데이터 포함
- 전송 확인 및 결과 출력

## Consumer 상세

`consumer.rb`는 다음 기능을 제공합니다:

- Consumer Group 설정 (`ruby-consumer-group`)
- 토픽 구독 (`test-topic`)
- 메시지 자동 커밋
- JSON 파싱 및 메시지 출력
- Ctrl+C로 종료 가능

## 환경 설정

### Kafka 브로커 설정

`docker-compose.yml`에서 다음 설정을 변경할 수 있습니다:

- **포트**: 기본값 9092
- **복제 팩터**: 단일 브로커이므로 1로 설정
- **자동 토픽 생성**: 활성화됨

### Ruby Client 설정

`producer.rb` 및 `consumer.rb`에서 다음을 수정할 수 있습니다:

- **bootstrap.servers**: Kafka 브로커 주소
- **topic**: 사용할 토픽 이름
- **group.id**: Consumer Group ID

## 중지 및 정리

### Kafka 중지

```bash
docker-compose down
```

### 데이터까지 완전히 삭제

```bash
docker-compose down -v
```

## 트러블슈팅

### Kafka 연결 실패

Kafka가 완전히 시작되기까지 10-20초 소요됩니다. 다음 명령으로 상태 확인:

```bash
docker-compose logs kafka
```

### rdkafka 설치 오류

rdkafka는 librdkafka C 라이브러리가 필요합니다:

**macOS:**
```bash
brew install librdkafka
```

**Ubuntu/Debian:**
```bash
sudo apt-get install librdkafka-dev
```

## KRaft 모드란?

KRaft (Kafka Raft)는 Apache Kafka 2.8부터 도입된 새로운 메타데이터 관리 방식입니다:

- ZooKeeper 의존성 제거
- 더 간단한 아키텍처
- 빠른 시작 시간
- 향상된 확장성

Kafka 3.3부터 프로덕션 환경에서 사용 가능하며, 향후 ZooKeeper는 완전히 deprecated될 예정입니다.

## 참고 자료

- [Apache Kafka Documentation](https://kafka.apache.org/documentation/)
- [KRaft: Apache Kafka Without ZooKeeper](https://kafka.apache.org/documentation/#kraft)
- [rdkafka Ruby Client](https://github.com/appsignal/rdkafka-ruby)
