from fastapi import FastAPI, Request
from fastapi.templating import Jinja2Templates
from data import generate_uber_ride_confirmation
from connection import send_to_msk

app = FastAPI()
templates = Jinja2Templates(directory="templates")

@app.get("/")
def booking_home(request: Request):
    # ✅ FIX: New Starlette syntax - request passed as keyword argument
    return templates.TemplateResponse(request=request, name="home.html")


@app.get("/book")
def book_ride(request: Request):
    ride = generate_uber_ride_confirmation()
    result = send_to_msk(ride)
    return templates.TemplateResponse(request=request, name="confirmation.html")


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)