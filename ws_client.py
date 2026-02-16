import asyncio
import websockets

async def main():
    uri = "ws://127.0.0.1:5000/api/v1/updates"
    async with websockets.connect(uri) as ws:
        print("Connected. Waiting for events…")
        while True:
            msg = await ws.recv()
            print(msg)

if __name__ == '__main__':
    asyncio.run(main())