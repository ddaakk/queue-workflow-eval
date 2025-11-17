require 'rdkafka'
require 'json'

# Redpanda Producer 설정
config = {
  'bootstrap.servers': 'localhost:19092',
  'client.id': 'ruby-producer'
}

producer = Rdkafka::Config.new(config).producer

# 메시지 전송 함수
def send_message(producer, topic, message)
  begin
    # 메시지를 JSON 형태로 변환
    payload = {
      timestamp: Time.now.to_i,
      message: message,
      producer: 'ruby-redpanda-producer'
    }.to_json

    delivery_report = producer.produce(
      topic: topic,
      payload: payload,
      key: "key-#{Time.now.to_i}"
    ).wait

    puts "✓ Message sent to topic '#{topic}'"
    puts "  Partition: #{delivery_report.partition}"
    puts "  Offset: #{delivery_report.offset}"
    puts "  Payload: #{payload}"
    puts

    true
  rescue Rdkafka::RdkafkaError => e
    puts "✗ Error sending message: #{e.message}"
    false
  end
end

# 메인 실행 부분
puts "="*60
puts "Redpanda Producer (Ruby Client)"
puts "="*60
puts

topic = 'test-topic'

# 연결 테스트
puts "Connecting to Redpanda at localhost:19092..."
puts

# 여러 메시지 전송
messages = [
  "Hello from Ruby Redpanda Producer!",
  "This is a test message",
  "Redpanda is working!",
  "Message number #{rand(1000)}",
  "Timestamp: #{Time.now}"
]

messages.each_with_index do |msg, index|
  puts "[Message #{index + 1}/#{messages.length}]"
  send_message(producer, topic, msg)
  sleep 1
end

# Producer 종료
producer.close

puts "="*60
puts "Producer finished. All messages sent!"
puts "="*60
