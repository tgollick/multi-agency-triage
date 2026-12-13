# Day 1 Data Profiling Observations

### CAD

* **`subject_dob`:** formatting is mixed throughout, need some kind of normalisation to allow checks between data sources

* **`subject_name`:** needs some whitespace removal as some entries contain whitespace

* **`call_recievied_at`:** again a mix of formatting throughout, some with timezone awareness, some timezone naive, some with just simply completely different formatting without the consideration of timezone aware/naive, needs normalisation

* **`location_text`:** sometimes represents a address, sometimes contains additional context relating to the incident, e.g. Car Park Level 2, Harbour Way. Need to think of some way to normalise to allow comparison between location to be made (maybe fallback on postcode then gather detail from location_text is formatting is correct)

* **`postcode`:** again formatting differs throughout, some with spaces inbetween, some lower, some upper case, needs normalising

* **`contact_phone`:** again formatting differs, sometimes there is a space in the middle of the phone number sometimes just a value with no space. normalising needed.

* **null audit findings:** showing 2 records with no `location_text`, `postcode`, `cad_priority`, `intel_marker`, `incident_category`, `cad_status` and `cad_notes`, alongside 1 record/s with no `call_received_at`, `updated_at`, `caller_type`, `subject_name`, these are most likely corrupted records and would either need to be updated or remove from the data/ignored

* **enum validation checks:** formatting needs sorting again for `cad_priority`, some inputs with uppercase, some lower, some with invalid inputs such as `high`, `NULL` and a postcode which was clearly user error on input

### LA Safeguarding

* **`alert_created_date`:** inconsitency with formatting again, rows I have seen are all timezone naive but have different formatting so need normalising

* **`last_reviewed_date`:** again same issue as abovce, all timezone naive but formatting differs throughout records

* **`dob`:** formatting differs again, needs normalising

* **`full_name`:** formatting also differs, some have `LASTNAME, Firstname` with some records simply being `Firstname Lastname`, needs normalising so we know what the correct firstname and lastname is for checks between other data sources

* **`nhs_no`:** formatting also differs, some with spaces inbetween, some with just the value and no spaces

* **`alert_level`:** seems to be different values passed in with different formatting some such as `STATUTORY_ADULT` and some with values such as `Vulnerable adult`, one normalised standard should be used with fixed values that can appear rather than whatever the user inputs, provides normalisation throughout this field

* **`home_postcode`:** same issue as the previous data source, some all capitals with no space, some all lowercase with space, needs normalising for comparison checks later down the line

* **null audit findings:** 1 record without a `full_name` and 2 records without a `dob`, `home_postcode`, `alert_level`, `risk_category`, `lead_social_worker`, `restricted_flag`, `active_flag` and `case_notes`. again these are most likely corrupt rows/record and would need to either be ignore or updated to provide useful data/re-complete the record/s

* **enum validation checks:** `restricted_flag` contains more than the `'Y'` and `'N'`. Values such as `true` and `FALSE` exist which need normalising to `Y` and `N` and there are two entries with `NULL`

### NHS

* **`patient.nhs_number`:** formatting issue again as mentioned above, some with spaces so without, need to strip whitespace and normalise

* **`triage_timestamp`:** can see from the 5 rows I can see that there are some values in different formats, some with timezone aware and some with timezone naive

* **`patient.postcode`:** can see extra spaces in the middle of the postcode, ideally need to strip whitespace and normalise data in line with other formatting changes in other data sources for comparisons later down the line

* **`patient.nhs_number`:** some rows with `NULL` which as far as I can tell from the vendor data dictionary shouldn't be the case, these will need input of the values unless a comparison can be made and we have it in another data source potentially

* **null audit findings:** 79 records without a `preferred_response_guidance` or `crisis_team_phone` which limits the ability to chose the correct response for the police. 63 records without a middle name which could make entity resolution harder between data sources that do contain a middle name and 6 records without an `nhs_number` which as mentioned earlier is a given and should not be null, needs resolving

* **enum validation checks:** `acuity_band` contains more than the valid `RED`, `AMBER` and `GREEN` values. Lower case values of `RED`, `AMBER` and `GREEN` are found and 3 columns are just simply `NULL`

## Cross-Cutting Findings

* **Duplicate Primary Key Checks:** Lots of duplicate primary keys found throughout all data sources, need a way to provide some form of entity resolution to combine records.

* Overall with many of the fields we will look to use to merge records and have some form of entity resolution we will need to transform these fields to create a standard representation to ensure that merges and combining records from different sources is valid.

* Records with null values that are invalid should look to be either silently ignored or marked as corrupt so that when a user access that record they can see a notification and look to verify/add info where needed to fix the record.
