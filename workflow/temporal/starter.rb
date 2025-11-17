require 'temporalio/client'
require_relative 'workflow'

# Temporal 클라이언트 생성
client = Temporalio::Client.connect('localhost:7233', 'default')

puts "Starting workflows..."

# 5개의 테스트 워크플로우 시작
5.times do |i|
  order_id = "ORDER-#{i + 1}"
  workflow_id = "order-workflow-#{i + 1}"

  handle = client.start_workflow(
    OrderWorkflow,
    order_id,
    id: workflow_id,
    task_queue: 'order-queue'
  )

  puts "Started workflow: WorkflowID=#{handle.id}, RunID=#{handle.run_id}, OrderID=#{order_id}"

  # 워크플로우 사이에 약간의 대기
  sleep(0.5)
end

puts "\nAll workflows started successfully!"
puts "Visit http://localhost:8080 to view the Temporal UI"
