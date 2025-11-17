require 'rdkafka'
require 'json'
require 'benchmark'

# 벤치마크 설정
MESSAGE_COUNT = ENV['MESSAGE_COUNT']&.to_i || 1000
MESSAGE_SIZE = ENV['MESSAGE_SIZE']&.to_i || 100  # bytes
TOPIC = 'benchmark-topic'

puts "="*70
puts "Redpanda 성능 벤치마크"
puts "="*70
puts "메시지 개수: #{MESSAGE_COUNT}"
puts "메시지 크기: ~#{MESSAGE_SIZE} bytes"
puts "토픽: #{TOPIC}"
puts "="*70
puts

# Producer 벤치마크
def benchmark_producer(message_count, message_size, topic)
  config = {
    'bootstrap.servers': 'localhost:19092',
    'client.id': 'benchmark-producer'
  }

  producer = Rdkafka::Config.new(config).producer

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

        producer.produce(
          topic: topic,
          payload: payload,
          key: "key-#{i}"
        ).wait

        # Redpanda 전송 완료 시점 기록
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

  producer.close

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
def benchmark_consumer(expected_count, topic, delivery_timestamps)
  config = {
    'bootstrap.servers': 'localhost:19092',
    'group.id': 'benchmark-consumer-group',
    'auto.offset.reset': 'earliest',
    'enable.auto.commit': false
  }

  consumer = Rdkafka::Config.new(config).consumer
  consumer.subscribe(topic)

  puts "\n[컨슈머 벤치마크]"
  puts "-"*70

  start_time = Time.now
  received = 0
  latencies = []

  begin
    elapsed = Benchmark.measure do
      consumer.each do |message|
        received += 1
        receive_time = Time.now.to_f

        # Redpanda 내부 지연 계산 (Producer 전송 완료 ~ Consumer 수신)
        begin
          payload = JSON.parse(message.payload)
          message_id = payload['id']

          if delivery_timestamps[message_id]
            # Redpanda 브로커 통과 시간만 측정
            latency = (receive_time - delivery_timestamps[message_id]) * 1000
            latencies << latency
          end
        rescue JSON::ParserError
          # JSON 파싱 실패시 무시
        end

        # 진행 상황 출력 (10%마다)
        if received % (expected_count / 10) == 0
          percent = (received * 100.0 / expected_count).round
          print "\r진행률: #{percent}% (#{received}/#{expected_count})"
        end

        # 예상 메시지 수에 도달하면 종료
        break if received >= expected_count
      end
    end
  rescue Interrupt
    # Ctrl+C로 중단
  end

  end_time = Time.now
  duration = end_time - start_time

  consumer.close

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
  producer_results = benchmark_producer(MESSAGE_COUNT, MESSAGE_SIZE, TOPIC)

  puts "\n▶ 컨슈머 시작 전 2초 대기 중..."
  sleep 2

  puts "\n▶ 컨슈머 벤치마크 시작..."
  consumer_results = benchmark_consumer(MESSAGE_COUNT, TOPIC, producer_results[:delivery_timestamps])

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
rescue => e
  puts "\n\n에러: #{e.message}"
  puts e.backtrace
end
