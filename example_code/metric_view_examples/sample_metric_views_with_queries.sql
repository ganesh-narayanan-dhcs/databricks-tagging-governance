-- First Sample view
CREATE OR REPLACE VIEW license_and_certification_dev.gold.license_compliance_metric_vw
WITH METRICS
LANGUAGE YAML
COMMENT 'License compliance tracking including status (Active=1,Expired=0,Suspended=4,Pending=6), compliance reviews, inspections, and expirations.' 
AS $$
version: 1.0
source: license_and_certification_dev.gold.workload_rpt_vw

filter: "Application_status IN (1,0,4,6)"

fields:
  - name: "Month"
    expr: DATE_TRUNC('month', CURRENT_DATE)
    
  - name: "As Of Date"
    expr: CURRENT_DATE

  - name: "County"
    expr: County_Name
  
  - name: "Facility Name"
    expr: Facility_Name

  - name: "City"
    expr: Facility_address_city

  - name: "Application Status"
    expr: Application_status

  - name: "Days Until Expiration"
    expr: DATEDIFF(expiration_date, CURRENT_DATE)

  - name: "Compliance Risk Level"
    expr: |
      CASE
        WHEN Application_status = 4 THEN 'Critical'
        WHEN Application_status = 0 THEN 'Critical'
        WHEN expiration_date <= DATE_ADD(CURRENT_DATE, 30) THEN 'High'
        WHEN expiration_date <= DATE_ADD(CURRENT_DATE, 90) THEN 'Medium'
        WHEN Application_status = 6 THEN 'Low'
        ELSE 'Compliant'
      END

measures:
  - name: "Total Applications"
    expr: COUNT(DISTINCT appl_typ_id)

  - name: "Active Applications"
    expr: COUNT(DISTINCT CASE WHEN Application_status = 1 THEN appl_typ_id END)  

  - name: "Suspended Applications"
    expr: COUNT(DISTINCT CASE WHEN Application_status = 4 THEN appl_typ_id END)

  - name: "Expiring Within 90 Days"
    expr: |
      COUNT(DISTINCT CASE 
        WHEN expiration_date <= DATE_ADD(CURRENT_DATE, 90) AND Application_status = 1
        THEN appl_typ_id 
      END)
  - name: "Total_cap_by_facility" 
    expr: SUM(CASE WHEN COALESCE(Capacity_Total, 0) != 0 THEN Capacity_Total ELSE 0 END)
$$;

-- Sample query to retrieve from the view
SELECT
  `County`,
  `Facility Name`,
  `Application Status`,
  MEASURE(`Total Applications`) AS total_applications,
  MEASURE(`Expiring Within 90 Days`) AS active_applications_90d,
  MEASURE(`Total_cap_by_facility`)
FROM 
  license_and_certification_dev.gold.license_compliance_metric_vw 
WHERE County is NOT NULL
GROUP BY 
  1, 2, 3
ORDER BY 2;

select Facility_Name, sum(Capacity_Total)  
from license_and_certification_dev.gold.workload_rpt_vw 
where Capacity_Total != 0 and Capacity_Total is not null
group by Facility_Name
order by Facility_Name;

-- Second Sample view
CREATE OR REPLACE VIEW license_and_certification_dev.gold.application_stats_metric_vw
WITH METRICS
LANGUAGE YAML
AS $$
version: 1.0
source: license_and_certification_dev.gold.application_stats_vw
filter: "status IN (1,0)"

fields:
  - name: "Month"
    expr: DATE_TRUNC('month', CURRENT_DATE)
    
  - name: "As Of Date"
    expr: CURRENT_DATE

  - name: "Application"
    expr: application_id

  - name: "Program Name"
    expr: program_name

  - name: "Program Code"
    expr: program_code

  - name: "Application sub-type"
    expr: application_sub_type

  - name: "Application Status"
    expr: status

  - name: "Compliance Risk Level"
    expr: |
      CASE
        WHEN status = 0 THEN 'Critical'
        ELSE 'Compliant'
      END

measures:
  - name: "Application Count"
    expr: COUNT(DISTINCT application_id)

  - name: "Active Applications"
    expr: COUNT(DISTINCT CASE WHEN status = 1 THEN application_id END)
    window:
      - order: "As Of Date"
        range: trailing 90 day
        semiadditive: last

  - name: "Active to Total Applications Ratio"
    expr: (COUNT(DISTINCT CASE WHEN status = 1 THEN application_id END) / COUNT(DISTINCT application_id)) * 100

  - name: "Alcohol and/or Other Drug"
    expr: COUNT(DISTINCT CASE WHEN program_code = 'AOD' THEN application_id END)
    window:
      - order: "As Of Date"
        range: current
        semiadditive: last

  - name: "Licensure Application"
    expr: COUNT(DISTINCT CASE WHEN application_sub_type = 'Licensure' THEN application_id END)
    window:
      - order: "As Of Date"
        range: current
        semiadditive: last
$$;

-- Sample query to retrieve from the view
SELECT
  `Application`,
  MEASURE(`Active Applications`) AS active_applications_90d,
  MEASURE(`Application Count`) AS Total_Applications
FROM license_and_certification_dev.gold.application_stats_metric_vw
GROUP BY 1;



