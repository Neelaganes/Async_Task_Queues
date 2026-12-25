from pydantic import BaseModel, Field

class OrderRequest(BaseModel):
    customer_name: str
    product_name: str
    quantity: int = Field(gt=0)