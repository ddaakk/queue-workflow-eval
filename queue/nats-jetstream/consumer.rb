require 'nats/client'
require 'json'

# NATS JetStream Consumer 설정
nats_url = 'nats://localhost:4222'

puts "="*60
puts "NATS JetStream Consumer (Ruby Client)"
puts "="*60
puts

puts "NATS 서버 연결 중: #{nats_url}..."

begin
  # NATS 연결
  nats = NATS.connect(nats_url)

  # JetStream 컨텍스트 생성
  js = nats.jetstream

  # Stream 설정
  stream_name = 'TEST_STREAM'
  consumer_name = 'ruby-consumer'
  subject = 'test.>'

  # Consumer 생성 또는 가져오기
  begin
    consumer_info = js.consumer_info(stream_name, consumer_name)
    puts "기존 Consumer 사용: #{consumer_name}"
  rescue NATS::JetStream::Error::NotFound
    puts "새로운 Consumer 생성: #{consumer_name}"
    js.add_consumer(
      stream_name,
      durable_name: consumer_name,
      ack_policy: :explicit,
      filter_subject: subject,
      deliver_policy: :all
    )
  end

  puts "Subject 구독: #{subject}"
  puts "메시지 대기 중... (Ctrl+C로 중지)"
  puts

  # 메시지 처리 함수
  def process_message(msg, message_count)
    begin
      # JSON 파싱 시도
      payload = JSON.parse(msg.data)

      puts "="*60
      puts "수신된 메시지:"
      puts "-"*60
      puts "Subject: #{msg.subject}"
      puts "Sequence: #{msg.metadata.sequence.stream}"
      puts "Consumer Seq: #{msg.metadata.sequence.consumer}"
      puts "Timestamp: #{Time.at(payload['timestamp'])}" if payload['timestamp']
      puts "Message: #{payload['message']}"
      puts "Producer: #{payload['producer']}" if payload['producer']
      puts "Index: #{payload['index']}" if payload['index']
      puts "="*60
      puts
    rescue JSON::ParserError
      # JSON이 아닌 경우 원본 메시지 출력
      puts "="*60
      puts "수신된 메시지 (Raw):"
      puts "-"*60
      puts "Subject: #{msg.subject}"
      puts "Data: #{msg.data}"
      puts "="*60
      puts
    end
  end

  # PullSubscription 생성
  psub = js.pull_subscribe(subject, consumer_name)

  message_count = 0

  # 메시지 소비 시작
  loop do
    begin
      # 메시지 가져오기 (최대 10개, 5초 대기)
      msgs = psub.fetch(10, timeout: 5)

      msgs.each do |msg|
        message_count += 1
        puts "[메시지 ##{message_count}]"
        process_message(msg, message_count)

        # 메시지 확인 (ACK)
        msg.ack
      end
    rescue NATS::IO::Timeout
      # 타임아웃은 정상 동작 (메시지가 없을 때)
      print "."
      sleep 1
    end
  end

rescue Interrupt
  puts
  puts "="*60
  puts "사용자에 의해 Consumer 중지됨"
  puts "전체 소비한 메시지: #{message_count}"
  puts "="*60
rescue NATS::IO::NoServersError => e
  puts "✗ NATS 서버에 연결할 수 없습니다: #{e.message}"
  puts "  docker-compose up -d 명령으로 NATS 서버를 먼저 시작하세요."
rescue => e
  puts "✗ 에러 발생: #{e.message}"
  puts e.backtrace
ensure
  nats.close if nats
  puts "Consumer 연결 종료 완료"
end
