select
    product_id as urun,
    order_date as gun,
    sum(quantity) as toplam,
    count(*) as sayi
from {{ source('aws_product_p', 'product_aws_procesed') }}
group by product_id, order_date