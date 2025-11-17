require 'nats/client'
require 'json'
require 'benchmark'

# 벤치마크 설정
MESSAGE_COUNT = ENV['MESSAGE_COUNT']&.to_i || 1000
MESSAGE_SIZE = ENV['MESSAGE_SIZE']&.to_i || 100  # bytes
STREAM_NAME = 'BENCHMARK_STREAM'
SUBJECT = 'benchmark.test'

puts "="*70
puts "NATS JetStream 성능 벤치마크"
puts "="*70
puts "메시지 개수: #{MESSAGE_COUNT}"
puts "메시지 크기: ~#{MESSAGE_SIZE} bytes"
puts "Stream: #{STREAM_NAME}"
puts "Subject: #{SUBJECT}"
puts "="*70
puts

# Stream 초기화
def setup_stream(js, stream_name, subject)
  begin
    # 기존 Stream 삭제
    js.delete_stream(stream_name)
    puts "기존 Stream 삭제됨"
  rescue NATS::JetStream::Error::NotFound
    # Stream이 없으면 무시
  end

  # 새로운 Stream 생성
  js.add_stream(
    name: stream_name,
    subjects: ["#{subject.split('.').first}.>"],
    storage: :file,
    max_age: 3_600_000_000_000  # 1시간 (나노초 단위)
  )
  puts "새로운 Stream 생성: #{stream_name}"
end

# Producer 벤치마크
def benchmark_producer(message_count, message_size, stream_name, subject)
  nats = NATS.connect('nats://localhost:4222')
  js = nats.jetstream

  # Stream 설정
  setup_stream(js, stream_name, subject)

  # 메시지 생성 (지정된 크기에 맞춰)
  base_message = "x" * (message_size - 50)  # JSON 오버헤드 고려

  puts "\n[프로듀서 벤치마크]"
  puts "-"*70

  start_time = Time.now
  successful = 0
  failed = 0
  delivery_timestamps = {}  # 메시지 ID별 전송 완료 시점 저장

  elapsed = Benchmark.measure do
    message_count.times do |i|
      begin
        payload = {
          id: i,
          data: base_message
        }.to_json

        ack = js.publish(subject, payload)

        # NATS JetStream 전송 완료 시점 기록
        delivery_timestamps[i] = Time.now.to_f
        successful += 1

        # 진행 상황 출력 (10%마다)
        if (i + 1) % (message_count / 10) == 0
          percent = ((i + 1) * 100.0 / message_count).round
          print "\r진행률: #{percent}% (#{i + 1}/#{message_count})"
        end
      rescue => e
        failed += 1
      end
    end
  end

  end_time = Time.now
  duration = end_time - start_time

  nats.close

  puts "\n"
  puts "결과:"
  puts "  전체 메시지: #{message_count}"
  puts "  성공: #{successful}"
  puts "  실패: #{failed}"
  puts "  소요 시간: #{duration.round(3)}초"
  puts "  처리량: #{(successful / duration).round(2)} 메시지/초"
  puts "  데이터 전송률: #{((successful * message_size) / duration / 1024).round(2)} KB/초"
  puts "  평균 지연시간: #{((duration / successful) * 1000).round(3)} ms/메시지"
  puts "-"*70

  {
    successful: successful,
    failed: failed,
    duration: duration,
    throughput: (successful / duration).round(2),
    avg_latency: ((duration / successful) * 1000).round(3),
    delivery_timestamps: delivery_timestamps
  }
end

# Consumer 벤치마크
def benchmark_consumer(expected_count, stream_name, subject, delivery_timestamps)
  nats = NATS.connect('nats://localhost:4222')
  js = nats.jetstream

  consumer_name = 'benchmark-consumer'

  # Consumer 생성
  begin
    js.delete_consumer(stream_name, consumer_name)
  rescue NATS::JetStream::Error::NotFound
    # Consumer가 없으면 무시
  end

  js.add_consumer(
    stream_name,
    durable_name: consumer_name,
    ack_policy: :explicit,
    deliver_policy: :all
  )

  puts "\n[컨슈머 벤치마크]"
  puts "-"*70

  start_time = Time.now
  received = 0
  latencies = []

  # PullSubscription 생성
  psub = js.pull_subscribe(subject, consumer_name)

  begin
    elapsed = Benchmark.measure do
      while received < expected_count
        begin
          # 배치로 메시지 가져오기 (최대 100개)
          batch_size = [100, expected_count - received].min
          msgs = psub.fetch(batch_size, timeout: 5)

          msgs.each do |msg|
            received += 1
            receive_time = Time.now.to_f

            # NATS JetStream 내부 지연 계산 (Producer 전송 완료 ~ Consumer 수신)
            begin
              payload = JSON.parse(msg.data)
              message_id = payload['id']

              if delivery_timestamps[message_id]
                # NATS 브로커 통과 시간만 측정
                latency = (receive_time - delivery_timestamps[message_id]) * 1000
                latencies << latency
              end
            rescue JSON::ParserError
              # JSON 파싱 실패시 무시
            end

            # 메시지 확인 (ACK)
            msg.ack

            # 진행 상황 출력 (10%마다)
            if received % (expected_count / 10) == 0
              percent = (received * 100.0 / expected_count).round
              print "\r진행률: #{percent}% (#{received}/#{expected_count})"
            end

            # 예상 메시지 수에 도달하면 종료
            break if received >= expected_count
          end
        rescue NATS::IO::Timeout
          # 타임아웃 발생 - 더 이상 메시지가 없음
          break if received >= expected_count
        end
      end
    end
  rescue Interrupt
    # Ctrl+C로 중단
  end

  end_time = Time.now
  duration = end_time - start_time

  nats.close

  puts "\n"
  puts "결과:"
  puts "  전체 메시지: #{received}"
  puts "  소요 시간: #{duration.round(3)}초"
  puts "  처리량: #{(received / duration).round(2)} 메시지/초"

  unless latencies.empty?
    avg_latency = latencies.sum / latencies.size
    min_latency = latencies.min
    max_latency = latencies.max
    sorted = latencies.sort
    p50 = sorted[latencies.size / 2]
    p95 = sorted[(latencies.size * 0.95).to_i]
    p99 = sorted[(latencies.size * 0.99).to_i]

    puts "  종단간 지연시간:"
    puts "    평균: #{avg_latency.round(3)} ms"
    puts "    최소: #{min_latency.round(3)} ms"
    puts "    최대: #{max_latency.round(3)} ms"
    puts "    P50: #{p50.round(3)} ms"
    puts "    P95: #{p95.round(3)} ms"
    puts "    P99: #{p99.round(3)} ms"
  end
  puts "-"*70

  {
    received: received,
    duration: duration,
    throughput: (received / duration).round(2),
    latencies: latencies
  }
end

# 메인 실행
begin
  puts "\n▶ 프로듀서 벤치마크 시작..."
  producer_results = benchmark_producer(MESSAGE_COUNT, MESSAGE_SIZE, STREAM_NAME, SUBJECT)

  puts "\n▶ 컨슈머 시작 전 2초 대기 중..."
  sleep 2

  puts "\n▶ 컨슈머 벤치마크 시작..."
  consumer_results = benchmark_consumer(MESSAGE_COUNT, STREAM_NAME, SUBJECT, producer_results[:delivery_timestamps])

  # 전체 요약
  puts "\n"
  puts "="*70
  puts "요약"
  puts "="*70
  puts "프로듀서 처리량: #{producer_results[:throughput]} 메시지/초"
  puts "컨슈머 처리량: #{consumer_results[:throughput]} 메시지/초"
  puts "평균 프로듀서 지연시간: #{producer_results[:avg_latency]} ms"

  unless consumer_results[:latencies].empty?
    avg_e2e_latency = consumer_results[:latencies].sum / consumer_results[:latencies].size
    puts "평균 종단간 지연시간: #{avg_e2e_latency.round(3)} ms"
  end

  puts "="*70

rescue Interrupt
  puts "\n\n사용자에 의해 벤치마크가 중단되었습니다"
rescue NATS::IO::NoServersError => e
  puts "\n\n✗ NATS 서버에 연결할 수 없습니다: #{e.message}"
  puts "  docker-compose up -d 명령으로 NATS 서버를 먼저 시작하세요."
rescue => e
  puts "\n\n에러: #{e.message}"
  puts e.backtrace
end
