require 'temporalio/client'
require 'temporalio/worker'
require_relative 'workflow'
require_relative 'activities'

# Temporal 클라이언트 생성
client = Temporalio::Client.connect('localhost:7233', 'default')

# Worker 생성 및 설정
worker = Temporalio::Worker.new(
  client: client,
  task_queue: 'order-queue',
  workflows: [OrderWorkflow],
  activities: [
    ValidateOrderActivity,
    ProcessPaymentActivity,
    ShipOrderActivity,
    SendNotificationActivity
  ]
)

puts "Worker started, listening on order-queue..."
puts "Press Ctrl+C to stop"

# Worker 실행
worker.run(shutdown_signals: ['SIGINT', 'SIGTERM'])
