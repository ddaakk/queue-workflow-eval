require 'temporalio/workflow'
require_relative 'activities'

class OrderWorkflow < Temporalio::Workflow::Definition
  def execute(order_id)
    logger = Temporalio::Workflow.logger
    logger.info("OrderWorkflow started for OrderID: #{order_id}")

    begin
      # Step 1: 주문 검증
      validation_result = Temporalio::Workflow.execute_activity(
        ValidateOrderActivity,
        order_id,
        start_to_close_timeout: 10
      )
      logger.info("Order validated: #{validation_result}")

      # Step 2: 결제 처리
      payment_result = Temporalio::Workflow.execute_activity(
        ProcessPaymentActivity,
        order_id,
        start_to_close_timeout: 10
      )
      logger.info("Payment processed: #{payment_result}")

      # Step 3: 배송 처리
      shipping_result = Temporalio::Workflow.execute_activity(
        ShipOrderActivity,
        order_id,
        start_to_close_timeout: 10
      )
      logger.info("Order shipped: #{shipping_result}")

      # Step 4: 알림 발송
      notification_result = Temporalio::Workflow.execute_activity(
        SendNotificationActivity,
        order_id,
        start_to_close_timeout: 10
      )
      logger.info("Notification sent: #{notification_result}")

      result = "Order #{order_id} processed successfully!"
      logger.info("OrderWorkflow completed: #{result}")
      result

    rescue => e
      logger.error("OrderWorkflow failed: #{e.message}")
      raise
    end
  end
end
