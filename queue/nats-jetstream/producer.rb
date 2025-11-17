require 'nats/client'
require 'json'

# NATS JetStream Producer 설정
nats_url = 'nats://localhost:4222'

puts "="*60
puts "NATS JetStream Producer (Ruby Client)"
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
  subject = 'test.messages'

  # Stream이 존재하지 않으면 생성
  begin
    js.stream_info(stream_name)
    puts "기존 Stream 사용: #{stream_name}"
  rescue NATS::JetStream::Error::NotFound
    puts "새로운 Stream 생성: #{stream_name}"
    js.add_stream(
      name: stream_name,
      subjects: ['test.>'],
      storage: :file,
      max_age: 3_600_000_000_000  # 1시간 (나노초 단위)
    )
  end

  puts "Subject: #{subject}"
  puts

  # 메시지 전송 함수
  def send_message(js, subject, message, index)
    payload = {
      timestamp: Time.now.to_i,
      message: message,
      producer: 'ruby-nats-producer',
      index: index
    }.to_json

    # JetStream에 메시지 발행
    ack = js.publish(subject, payload)

    puts "✓ 메시지 전송 완료 (Subject: #{subject})"
    puts "  Stream: #{ack.stream}"
    puts "  Sequence: #{ack.seq}"
    puts "  Payload: #{payload}"
    puts

    true
  rescue => e
    puts "✗ 메시지 전송 실패: #{e.message}"
    false
  end

  # 여러 메시지 전송
  messages = [
    "Hello from Ruby NATS JetStream Producer!",
    "This is a test message",
    "NATS JetStream is working!",
    "Message number #{rand(1000)}",
    "Timestamp: #{Time.now}"
  ]

  messages.each_with_index do |msg, index|
    puts "[메시지 #{index + 1}/#{messages.length}]"
    send_message(js, subject, msg, index + 1)
    sleep 1
  end

  # 연결 종료
  nats.close

  puts "="*60
  puts "Producer 완료. 모든 메시지 전송 완료!"
  puts "="*60

rescue NATS::IO::NoServersError => e
  puts "✗ NATS 서버에 연결할 수 없습니다: #{e.message}"
  puts "  docker-compose up -d 명령으로 NATS 서버를 먼저 시작하세요."
rescue => e
  puts "✗ 에러 발생: #{e.message}"
  puts e.backtrace
end
