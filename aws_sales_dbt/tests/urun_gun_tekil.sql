select urun, gun, count(*) as tekrar
from {{ ref('sales_summary') }}
group by urun, gun
having count(*) >= 2