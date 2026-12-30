select product_id, coalesce(category, 'unknown') as category, weight_g
from {{ ref('stg_products') }} where op <> 'd'
