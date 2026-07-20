import json
import time
from datetime import datetime
from kafka import KafkaProducer
from faker import Faker

fake = Faker()

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    key_serializer=lambda k: k.encode("utf-8") if k else None,
)

REGIONS = ["North", "South", "East", "West"]
TOPIC = "transactions"


def generate_event() -> dict:
    return {
        "transaction_id": fake.uuid4(),
        "user_id": fake.random_int(min=1, max=1000),
        "amount": round(fake.pyfloat(min_value=1, max_value=500, right_digits=2), 2),
        "region": fake.random_element(REGIONS),
        "timestamp": datetime.utcnow().isoformat(),
    }


def main():
    print(f"Bắt đầu gửi event vào topic '{TOPIC}'... Ctrl+C để dừng.")
    count = 0
    try:
        while True:
            event = generate_event()
            # key = region để cùng region rơi vào cùng partition (giữ thứ tự)
            producer.send(TOPIC, key=event["region"], value=event)
            count += 1
            if count % 50 == 0:
                print(f"Đã gửi {count} events...")
            time.sleep(0.3)
    except KeyboardInterrupt:
        print(f"\nDừng lại. Tổng cộng đã gửi {count} events.")
    finally:
        producer.flush()
        producer.close()


if __name__ == "__main__":
    main()