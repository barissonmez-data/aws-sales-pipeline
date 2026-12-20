select urun, gun, toplam
from {{ ref('sales_summary') }}
where toplam <= 0