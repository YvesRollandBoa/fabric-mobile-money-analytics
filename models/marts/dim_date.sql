-- Calendrier : un jour par ligne entre les bornes date_debut et date_fin (dbt_project.yml).
-- Fabric Warehouse n'accepte pas les CTE récursives : on fabrique les nombres 0 à 9999
-- en croisant quatre fois la liste des chiffres.
with chiffres as (
    select n from (values (0), (1), (2), (3), (4), (5), (6), (7), (8), (9)) as t (n)
),

nombres as (
    select m.n * 1000 + c.n * 100 + d.n * 10 + u.n as n
    from chiffres as m
    cross join chiffres as c
    cross join chiffres as d
    cross join chiffres as u
),

jours as (
    select dateadd(day, n, cast('{{ var("date_debut") }}' as date)) as date_jour
    from nombres
    where dateadd(day, n, cast('{{ var("date_debut") }}' as date)) <= cast('{{ var("date_fin") }}' as date)
),

calcul as (
    select
        date_jour,
        datediff(day, cast('1900-01-01' as date), date_jour) % 7 as rang_semaine   -- 0 = lundi (le 1er janvier 1900 était un lundi)
    from jours
)

select
    date_jour,
    year(date_jour) as annee,
    datepart(quarter, date_jour) as trimestre,
    month(date_jour) as mois,
    cast(case month(date_jour)
        when 1 then 'janvier' when 2 then 'février' when 3 then 'mars' when 4 then 'avril'
        when 5 then 'mai' when 6 then 'juin' when 7 then 'juillet' when 8 then 'août'
        when 9 then 'septembre' when 10 then 'octobre' when 11 then 'novembre' else 'décembre'
    end as varchar(10)) as nom_mois,
    year(date_jour) * 100 + month(date_jour) as annee_mois,                         -- 202503 : tri chronologique
    day(date_jour) as jour_du_mois,
    rang_semaine + 1 as jour_semaine,                                                -- 1 = lundi … 7 = dimanche
    cast(case rang_semaine
        when 0 then 'lundi' when 1 then 'mardi' when 2 then 'mercredi' when 3 then 'jeudi'
        when 4 then 'vendredi' when 5 then 'samedi' else 'dimanche'
    end as varchar(10)) as nom_jour,
    cast(case when rang_semaine >= 5 then 1 else 0 end as bit) as est_weekend,
    cast(case when day(date_jour) >= 25 or day(date_jour) <= 4 then 1 else 0 end as bit) as est_periode_paie
from calcul
