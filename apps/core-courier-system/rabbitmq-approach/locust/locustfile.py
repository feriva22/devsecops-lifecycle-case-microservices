import random
import string
import time
from locust import HttpUser, task, between


class CourierUser(HttpUser):
    wait_time = between(0.5, 2)
    host = "http://first-mile:8080"

    def generate_package_id(self):
        ts = int(time.time() * 1000)
        suffix = ''.join(random.choices(string.ascii_uppercase + string.digits, k=4))
        return f"PKG-{ts}-{suffix}"

    @task(10)
    def pickup_express(self):
        payload = {
            "package_id": self.generate_package_id(),
            "sender_address": random.choice([
                "Jl. Sudirman No. 10, Jakarta",
                "Jl. Thamrin No. 5, Jakarta",
                "Jl. Gatot Subroto No. 22, Jakarta",
                "Jl. Kuningan No. 8, Jakarta",
            ]),
            "weight_kg": round(random.uniform(0.5, 15.0), 1),
            "priority": "express",
            "courier_id": f"CRR-{random.randint(1, 20):03d}",
        }
        self.client.post("/pickup", json=payload)

    @task(7)
    def pickup_regular(self):
        payload = {
            "package_id": self.generate_package_id(),
            "sender_address": random.choice([
                "Jl. Merdeka No. 1, Bandung",
                "Jl. Diponegoro No. 15, Surabaya",
                "Jl. Ahmad Yani No. 30, Semarang",
                "Jl. Malioboro No. 12, Yogyakarta",
            ]),
            "weight_kg": round(random.uniform(1.0, 40.0), 1),
            "priority": "regular",
            "courier_id": f"CRR-{random.randint(1, 20):03d}",
        }
        self.client.post("/pickup", json=payload)

    @task(2)
    def pickup_heavy(self):
        payload = {
            "package_id": self.generate_package_id(),
            "sender_address": "Jl. Industri No. 99, Bekasi",
            "weight_kg": round(random.uniform(35.0, 55.0), 1),
            "priority": "regular",
            "courier_id": f"CRR-{random.randint(1, 20):03d}",
        }
        self.client.post("/pickup", json=payload)

    @task(1)
    def health_check(self):
        self.client.get("/health")
