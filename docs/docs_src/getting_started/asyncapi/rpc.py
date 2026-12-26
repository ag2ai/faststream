from pydantic import BaseModel

from faststream import FastStream
from faststream.rabbit import RabbitBroker

broker = RabbitBroker()
app = FastStream(broker)


class GreetingRequest(BaseModel):
    name: str


class Greeting(BaseModel):
    text: str


@broker.subscriber(
    "greetings",
    title="Greet",
    reply_address_description="Client callback queue",
)
async def greet(request: GreetingRequest) -> Greeting:
    return Greeting(text=f"Hello, {request.name}!")
