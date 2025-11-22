# test_concurrent.py
import asyncio
import httpx
import time

payload = {"submission_id": "YOGESH12", "payload": {"amount": 1120}}

async def send(i):
    async with httpx.AsyncClient(timeout=60.0) as client:
        start = time.time()
        try:
            r = await client.post("http://127.0.0.1:8000/submit", json=payload)
            elapsed = time.time() - start
            print(i, elapsed, r.json())
        except Exception as e:
            print("err", i, e)

async def main():
    N = 100   # tune this up/down based on your machine
    await asyncio.gather(*[send(i) for i in range(N)])

if __name__ == "__main__":
    asyncio.run(main())
