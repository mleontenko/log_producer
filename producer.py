import json
import os
import time
from watchdog.observers import Observer
from watchdog.events import FileSystemEventHandler
from confluent_kafka import Producer


LOG_FILE_PATH = "../fastapi_service/logs/app.log"
KAFKA_TOPIC = "app_logs"
KAFKA_BROKER = "localhost:9092"


class LogHandler(FileSystemEventHandler):
    def __init__(self, producer, log_path):
        self.producer = producer
        self.log_path = log_path
        self.file = open(self.log_path, "r")
        self.file.seek(0, os.SEEK_END)  # Move to end of file initially

    def on_modified(self, event):
        # Only handle updates to the target log file
        if not event.src_path.endswith("app.log"):
            return

        for line in self.file:
            line = line.strip()
            if not line:
                continue

            try:
                log_obj = json.loads(line)
            except json.JSONDecodeError:
                # Skip lines that aren't valid JSON
                continue

            # 🔍 Filter condition: only send "ping" events
            if log_obj.get("message") == "Ping endpoint hit" or log_obj.get("endpoint") == "/ping":
                self.producer.produce(KAFKA_TOPIC, value=json.dumps(log_obj).encode("utf-8"))
                print(f"✅ Sent to Kafka: {log_obj}")
        
        self.producer.flush()


def main():
    print("Starting log producer... (filtering only ping events)")
    producer = Producer({"bootstrap.servers": KAFKA_BROKER})
    event_handler = LogHandler(producer, LOG_FILE_PATH)
    observer = Observer()
    observer.schedule(event_handler, path=os.path.dirname(LOG_FILE_PATH), recursive=False)
    observer.start()

    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        observer.stop()
    observer.join()


if __name__ == "__main__":
    main()
