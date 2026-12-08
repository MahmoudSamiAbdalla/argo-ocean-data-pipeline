-- Business-ready summary built on the star schema: averages per depth layer and year.
-- Why dbt: transformations live as versioned SQL with tests, not hidden in dashboards.
select
    l.LayerName,
    l.DepthLayerKey,
    t.Year,
    avg(f.TemperatureC) as AvgTempC,
    avg(f.SalinityPsu)  as AvgSalinity,
    count(*)            as Readings
from {{ source('ocean', 'FactOceanReadings') }} f
join {{ source('ocean', 'DimDepthLayer') }} l on l.DepthLayerKey = f.DepthLayerKey
join {{ source('ocean', 'DimTime') }} t on t.TimeKey = f.TimeKey
group by l.LayerName, l.DepthLayerKey, t.Year
