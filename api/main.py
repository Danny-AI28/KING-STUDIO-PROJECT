from fastapi.middleware.cors import CORSMiddleware
app.add_middleware(
    CORSMiddleware,
    allow_origins=["https://web-porfolio-sigma.vercel.app"],
    allow_methods=["*"],
    allow_headers=["*"],
)

