require 'temporalio/activity'

# 주문 검증 액티비티
class ValidateOrderActivity < Temporalio::Activity::Definition
  def execute(order_id)
    puts "[Activity] Validating order: #{order_id}"

    # 작업 시뮬레이션
    sleep(1)

    result = "Order #{order_id} is valid"
    puts "[Activity] Order validation completed: #{result}"
    result
  end
end

# 결제 처리 액티비티
class ProcessPaymentActivity < Temporalio::Activity::Definition
  def execute(order_id)
    puts "[Activity] Processing payment for order: #{order_id}"

    # 결제 처리 시뮬레이션
    sleep(2)

    result = "Payment processed for order #{order_id}"
    puts "[Activity] Payment processing completed: #{result}"
    result
  end
end

# 배송 처리 액티비티
class ShipOrderActivity < Temporalio::Activity::Definition
  def execute(order_id)
    puts "[Activity] Shipping order: #{order_id}"

    # 배송 처리 시뮬레이션
    sleep(1)

    result = "Order #{order_id} has been shipped"
    puts "[Activity] Order shipping completed: #{result}"
    result
  end
end

# 알림 발송 액티비티
class SendNotificationActivity < Temporalio::Activity::Definition
  def execute(order_id)
    puts "[Activity] Sending notification for order: #{order_id}"

    # 알림 발송 시뮬레이션
    sleep(0.5)

    result = "Notification sent for order #{order_id}"
    puts "[Activity] Notification completed: #{result}"
    result
  end
end
