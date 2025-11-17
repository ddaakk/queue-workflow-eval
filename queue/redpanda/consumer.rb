require 'rdkafka'
require 'json'

# Redpanda Consumer 설정
config = {
  'bootstrap.servers': 'localhost:19092',
  'group.id': 'ruby-consumer-group',
  'auto.offset.reset': 'earliest',
  'enable.auto.commit': true
}

consumer = Rdkafka::Config.new(config).consumer

# 메시지 처리 함수
def process_message(message)
  begin
    # JSON 파싱 시도
    payload = JSON.parse(message.payload)

    puts "="*60
    puts "Received Message:"
    puts "-"*60
    puts "Topic: #{message.topic}"
    puts "Partition: #{message.partition}"
    puts "Offset: #{message.offset}"
    puts "Key: #{message.key}"
    puts "Timestamp: #{Time.at(payload['timestamp'])}" if payload['timestamp']
    puts "Message: #{payload['message']}"
    puts "Producer: #{payload['producer']}" if payload['producer']
    puts "="*60
    puts
  rescue JSON::ParserError
    # JSON이 아닌 경우 원본 메시지 출력
    puts "="*60
    puts "Received Message (Raw):"
    puts "-"*60
    puts "Topic: #{message.topic}"
    puts "Partition: #{message.partition}"
    puts "Offset: #{message.offset}"
    puts "Key: #{message.key}"
    puts "Payload: #{message.payload}"
    puts "="*60
    puts
  end
end

# 메인 실행 부분
puts "="*60
puts "Redpanda Consumer (Ruby Client)"
puts "="*60
puts

topic = 'test-topic'

# 토픽 구독
consumer.subscribe(topic)

puts "Subscribed to topic: #{topic}"
puts "Waiting for messages... (Press Ctrl+C to stop)"
puts

# 메시지 소비 시작
message_count = 0

begin
  consumer.each do |message|
    message_count += 1
    puts "[Message ##{message_count}]"
    process_message(message)
  end
rescue Interrupt
  puts
  puts "="*60
  puts "Consumer stopped by user"
  puts "Total messages consumed: #{message_count}"
  puts "="*60
ensure
  consumer.close
  puts "Consumer closed successfully"
end
