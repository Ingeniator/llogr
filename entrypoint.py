from fastapi import FastAPI
import uvicorn


app = FastAPI()


@app.get("/")
def root():
    return {"msg": "Hello World!"}


if __name__ == "__main__":
    uvicorn.run("entrypoint:app", host="0.0.0.0", port=5000)
