/* =====================================================================
   SVoC Dimensional Model - DimAgeGroup Creation (Pipeline-Safe Version)
   Target          : MS Fabric Warehouse (wh_gold)
   Recreated from  : nb_dim_age_group.py (PySpark notebook)
   Purpose         : Build and populate the Age Group dimension table.
                     No result sets are returned - safe for use in a
                     Fabric pipeline "Stored Procedure" activity.
   ===================================================================== */

CREATE OR ALTER PROCEDURE dimensions.usp_BuildDimAgeGroup
AS
BEGIN
    SET NOCOUNT ON;

    BEGIN TRY

        PRINT 'Starting DimAgeGroup creation process...';

        /* -----------------------------------------------------------
           1. Drop and recreate the target table
           (equivalent to df.write.mode("overwrite") in the notebook)
           ----------------------------------------------------------- */
        IF OBJECT_ID('dimensions.dim_age_group', 'U') IS NOT NULL
            DROP TABLE dimensions.dim_age_group;

        CREATE TABLE dimensions.dim_age_group
        (
            AgeGroupKey                BIGINT          NOT NULL,
            AgeGroupCode                VARCHAR(20)     NOT NULL,
            AgeGroupName                VARCHAR(50)     NOT NULL,
            AgeGroupDescription         VARCHAR(50)     NOT NULL,
            MinAge                      INT             NOT NULL,
            MaxAge                      INT             NOT NULL,
            AgeRangeYears                INT             NOT NULL,
            EducationStage               VARCHAR(50)     NOT NULL,
            PrimaryServiceArea           VARCHAR(50)     NOT NULL,
            ServiceDescription           VARCHAR(100)    NOT NULL,
            PrimaryLegislation           VARCHAR(50)     NOT NULL,
            SortOrder                    INT             NOT NULL,
            IsEarlyYears                 BIT             NOT NULL,
            IsPreSchool                  BIT             NOT NULL,
            IsSchoolAge                  BIT             NOT NULL,
            IsStatutoryEducation         BIT             NOT NULL,
            IsVulnerableGroup            BIT             NOT NULL,
            IsTransitionAge              BIT             NOT NULL,
            RequiresParentalConsent      BIT             NOT NULL,
            EligibleForChildcare         BIT             NOT NULL,
            EligibleForFSM               BIT             NOT NULL,
            EligibleForYouthJustice      BIT             NOT NULL,
            EligibleForLeavingCare       BIT             NOT NULL,
            IsActive                     BIT             NOT NULL,
            CreatedDate                  DATETIME2(6)    NOT NULL
        );

        PRINT 'Target table dimensions.dim_age_group (re)created';

        /* -----------------------------------------------------------
           2. Base age group definitions
           (equivalent to create_age_group_definitions() in the notebook)
           ----------------------------------------------------------- */
        ;WITH AgeGroupDefinitions AS
        (
            SELECT *
            FROM (VALUES
                -- AgeGroupCode,     AgeGroupName,        AgeGroupDescription,  MinAge, MaxAge, EducationStage,      PrimaryServiceArea,    ServiceDescription,                     IsEarlyYears, IsPreSchool, IsSchoolAge
                ('PRENATAL',        'Pre-natal',          'Before birth',        -1,    -1,    'Pre-birth',          'Health Services',      'Maternity and pre-natal support',       1, 0, 0),
                ('INFANT',          'Infant',             '0-2 years',            0,     2,    'Early Years',        'Health/Social Care',   'Health visitor, early intervention',    1, 1, 0),
                ('PRESCHOOL',       'Pre-school',         '3-4 years',            3,     4,    'Early Years',        'Early Years Settings', 'Nursery, pre-school education',         1, 1, 0),
                ('PRIMARY_EARLY',   'Primary (Early)',    '5-7 years',            5,     7,    'Primary',            'Education',             'Key Stage 1, foundation learning',      0, 1, 1),
                ('PRIMARY_MIDDLE',  'Primary (Middle)',   '8-11 years',           8,    11,    'Primary',            'Education',             'Key Stage 2, core curriculum',          0, 1, 1),
                ('SECONDARY_EARLY', 'Secondary (Early)',  '12-14 years',         12,    14,    'Secondary',          'Education',             'Key Stage 3, broad curriculum',         0, 0, 1),
                ('SECONDARY_GCSE',  'Secondary (GCSE)',   '15-16 years',         15,    16,    'Secondary',          'Education',             'Key Stage 4, GCSE preparation',         0, 0, 1),
                ('POST16',          'Post-16',            '17-18 years',         17,    18,    'Further Education',  'Education/Training',   'A-levels, apprenticeships, college',    0, 0, 1),
                ('YOUNG_ADULT',     'Young Adult',        '19-25 years',         19,    25,    'Transition',         'Adult Services',        'Leaving care, independence support',    0, 0, 0),
                ('UNKNOWN',         'Unknown Age',        'Age not specified',  -999,  999,    'Unknown',            'All Services',          'Age not recorded or invalid',           0, 0, 0)
            ) AS d (AgeGroupCode, AgeGroupName, AgeGroupDescription, MinAge, MaxAge,
                    EducationStage, PrimaryServiceArea, ServiceDescription,
                    IsEarlyYears, IsPreSchool, IsSchoolAge)
        ),

        /* -----------------------------------------------------------
           3. Derived business attributes
           (equivalent to the .withColumn() chain in build_dim_age_group())
           ----------------------------------------------------------- */
        AgeGroupDerived AS
        (
            SELECT
                ROW_NUMBER() OVER (ORDER BY
                    CASE AgeGroupCode
                        WHEN 'PRENATAL'        THEN 0
                        WHEN 'INFANT'           THEN 1
                        WHEN 'PRESCHOOL'        THEN 2
                        WHEN 'PRIMARY_EARLY'    THEN 3
                        WHEN 'PRIMARY_MIDDLE'   THEN 4
                        WHEN 'SECONDARY_EARLY'  THEN 5
                        WHEN 'SECONDARY_GCSE'   THEN 6
                        WHEN 'POST16'           THEN 7
                        WHEN 'YOUNG_ADULT'      THEN 8
                        ELSE 999
                    END
                ) AS AgeGroupKey,

                AgeGroupCode,
                AgeGroupName,
                AgeGroupDescription,
                MinAge,
                MaxAge,
                (MaxAge - MinAge + 1)                              AS AgeRangeYears,
                EducationStage,
                PrimaryServiceArea,
                ServiceDescription,

                IsEarlyYears,
                IsPreSchool,
                IsSchoolAge,

                /* IsStatutoryEducation = IsSchoolAge */
                IsSchoolAge                                        AS IsStatutoryEducation,

                /* IsVulnerableGroup = AgeGroupCode in (INFANT, PRESCHOOL, YOUNG_ADULT) */
                CASE WHEN AgeGroupCode IN ('INFANT', 'PRESCHOOL', 'YOUNG_ADULT')
                     THEN CAST(1 AS BIT) ELSE CAST(0 AS BIT) END   AS IsVulnerableGroup,

                /* RequiresParentalConsent = MaxAge < 18 */
                CASE WHEN MaxAge < 18
                     THEN CAST(1 AS BIT) ELSE CAST(0 AS BIT) END   AS RequiresParentalConsent,

                /* IsTransitionAge = AgeGroupCode in (POST16, YOUNG_ADULT) */
                CASE WHEN AgeGroupCode IN ('POST16', 'YOUNG_ADULT')
                     THEN CAST(1 AS BIT) ELSE CAST(0 AS BIT) END   AS IsTransitionAge,

                /* PrimaryLegislation - nested when()/otherwise() */
                CASE
                    WHEN IsEarlyYears = 1            THEN 'Children Act / Early Years'
                    WHEN IsSchoolAge = 1              THEN 'Education Act'
                    WHEN AgeGroupCode = 'YOUNG_ADULT' THEN 'Care Leavers Act'
                    ELSE 'Children Act'
                END                                                 AS PrimaryLegislation,

                /* SortOrder */
                CASE AgeGroupCode
                    WHEN 'PRENATAL'        THEN 0
                    WHEN 'INFANT'           THEN 1
                    WHEN 'PRESCHOOL'        THEN 2
                    WHEN 'PRIMARY_EARLY'    THEN 3
                    WHEN 'PRIMARY_MIDDLE'   THEN 4
                    WHEN 'SECONDARY_EARLY'  THEN 5
                    WHEN 'SECONDARY_GCSE'   THEN 6
                    WHEN 'POST16'           THEN 7
                    WHEN 'YOUNG_ADULT'      THEN 8
                    ELSE 999
                END                                                 AS SortOrder,

                /* Service eligibility flags */
                IsEarlyYears                                        AS EligibleForChildcare,
                IsSchoolAge                                          AS EligibleForFSM,
                CASE WHEN MinAge >= 10
                     THEN CAST(1 AS BIT) ELSE CAST(0 AS BIT) END   AS EligibleForYouthJustice,
                CASE WHEN MinAge >= 16
                     THEN CAST(1 AS BIT) ELSE CAST(0 AS BIT) END   AS EligibleForLeavingCare,

                /* Metadata */
                CAST(1 AS BIT)                                       AS IsActive,
                SYSUTCDATETIME()                                     AS CreatedDate

            FROM AgeGroupDefinitions
        )

        /* -----------------------------------------------------------
           4. Insert final column set
           (equivalent to dim_age_group_final = dim_age_group.select(...))
           ----------------------------------------------------------- */
        INSERT INTO dimensions.dim_age_group
        (
            AgeGroupKey, AgeGroupCode, AgeGroupName, AgeGroupDescription,
            MinAge, MaxAge, AgeRangeYears, EducationStage, PrimaryServiceArea,
            ServiceDescription, PrimaryLegislation, SortOrder,
            IsEarlyYears, IsPreSchool, IsSchoolAge, IsStatutoryEducation,
            IsVulnerableGroup, IsTransitionAge, RequiresParentalConsent,
            EligibleForChildcare, EligibleForFSM, EligibleForYouthJustice,
            EligibleForLeavingCare, IsActive, CreatedDate
        )
        SELECT
            AgeGroupKey, AgeGroupCode, AgeGroupName, AgeGroupDescription,
            MinAge, MaxAge, AgeRangeYears, EducationStage, PrimaryServiceArea,
            ServiceDescription, PrimaryLegislation, SortOrder,
            IsEarlyYears, IsPreSchool, IsSchoolAge, IsStatutoryEducation,
            IsVulnerableGroup, IsTransitionAge, RequiresParentalConsent,
            EligibleForChildcare, EligibleForFSM, EligibleForYouthJustice,
            EligibleForLeavingCare, IsActive, CreatedDate
        FROM AgeGroupDerived;

        DECLARE @RecordCount INT = (SELECT COUNT(*) FROM dimensions.dim_age_group);
        PRINT 'DimAgeGroup built successfully: ' + CAST(@RecordCount AS VARCHAR(10)) + ' records';
        PRINT 'DIMAGEGROUP CREATION COMPLETED SUCCESSFULLY';

    END TRY
    BEGIN CATCH
        DECLARE @ErrMsg   NVARCHAR(4000) = ERROR_MESSAGE();
        DECLARE @ErrLine  INT            = ERROR_LINE();
        DECLARE @ErrProc  NVARCHAR(200)  = ERROR_PROCEDURE();

        PRINT 'Error building DimAgeGroup: ' + @ErrMsg
              + ' (Procedure: ' + ISNULL(@ErrProc, 'N/A')
              + ', Line: ' + CAST(@ErrLine AS VARCHAR(10)) + ')';

        THROW;
    END CATCH
END
GO

/* -----------------------------------------------------------
   Execute (e.g. from a Fabric pipeline Stored Procedure activity):
       EXEC dimensions.usp_BuildDimAgeGroup;
   ----------------------------------------------------------- */
