[![DOI](assets/images/zenodo.20085065.svg)](https://doi.org/10.5281/zenodo.20085065)

## **metAaRCive: Overview**

metAaRCive is a resource of metadata for published ancient animal genomes, curated by members of [AaRC](https://animal-adna.org/).
The resource is distributed as a tab-delimited text file `metAaRCive.txt`, with each row corresponding to a single genome/sample/individual.
The `individual-sheets` folder contains files where the `metAaRCive.txt` has been split across individual files corresponding to rough taxonomical groupings of organisms.

The `raw` folder holds a version of the resource that includes entries that did not pass validation, representing work-in-progress and will contain many formatting errors. The raw version is not recommended for most users, but is provided in case it might be useful to someone.

## **Get involved**

To contribute to the resource, join our Element channel (see https://animal-adna.org/about/) and find the metadata working group.

See the [GitHub wiki page](https://github.com/AaRC-Animal-aDNA-Research-Community/metAaRCive/wiki) for a general overview and introduction to the curation process.

## **Summary of curated metadata**

| Sheet | Entries released | Nuclear data | Mitochondrial data | Papers | Entries raw |
|---|---|---|---|---|---|
| african_bovids_wild | 65 | 65 | 0 | 2 | 65 |
| beluga | 53 | 53 | 53 | 2 | 53 |
| bos_bison | 303 | 303 | 187 | 13 | 303 |
| canids | 500 | 500 | 17 | 34 | 506 |
| capra | 145 | 145 | 79 | 9 | 151 |
| cervinae | 47 | 1 | 47 | 5 | 47 |
| columbidae | 97 | 97 | 0 | 5 | 97 |
| elephantidae | 55 | 55 | 50 | 8 | 311 |
| felinae | 187 | 187 | 185 | 12 | 187 |
| hippos | 2 | 2 | 2 | 2 | 2 |
| land_snails | 2 | 2 | 2 | 2 | 2 |
| nh_primates | 15 | 4 | 15 | 8 | 15 |
| ovis | 233 | 149 | 153 | 13 | 575 |
| rhinocerotidae | 72 | 4 | 71 | 7 | 72 |
| rodent | 65 | 41 | 65 | 4 | 65 |
| sirenia | 13 | 13 | 13 | 3 | 13 |
| sturgeon | 6 | 6 | 6 | 2 | 6 |
| sus | 308 | 308 | 0 | 4 | 354 |
| ursus | 78 | 22 | 74 | 15 | 78 |
| Summary | 2246 | 1957 | 1019 | 150 | 2902 |

## **Field definitions**

| Field | Description |
|---|---|
| samp_name | Sample name, the primary ID used in the DNA paper |
| source_mat_id | Any archaeology/museum ID(s) that exist for the sample |
| sample_alt_lab_ids | Optional: Any other sample aliases or IDs |
| biosamples_accession | BioSamples accession(s), can be more than one if incorrectly registered multiple times |
| tissue_type | Sampled tissue or element (Uberon ontology: https://www.ebi.ac.uk/ols4/ontologies/uberon) |
| molecular_sex | Genetically inferred sex |
| molecular_sex_reference | Reference/publication for molecular sex inference. If an unpublished inference: "AaRC curator" |
| samp_taxon_common | Sample taxon common name |
| samp_taxon_ID | NCBI taxonomy ID (https://www.ncbi.nlm.nih.gov/taxonomy), if one exists for the species |
| specific_host | The taxonomic (Latin) name of the host from which the tissue/DNA originated, to as low a level as possible. |
| latitude | Latitude where the sample was found |
| longitude | Longitude where the sample was found |
| geo_loc_name | geographic location (country and/or sea,region) |
| site_name | Name of archaelogical or natural site where remains were found. If there is no relevant site name, this can also be some geographical label, e.g. an island or village. If there are multiple names (including in multiple languages), can indicate these separated by "/" |
| sample_age | Point estimate, cal BP radiocarbon date if available, or other point estimate, relative to an age 0 at the year 1950. This should be a number directly usable in analyses. If a sample is more recent than 1950, give a negative number. If only a range is available, use the midpoint of the range. |
| sample_age_upper | Upper (older) end of date range: the larger of the two values |
| sample_age_lower | Lower (younger) end of date range: the smaller of the two values |
| sample_age_inference_methods | The method used to infer the sample age |
| c14_age | Uncalibrated C14 age, BP |
| c14_age_sd | C14 standard deviation |
| c14_lab_code | C14 lab code |
| sample_age_reference | Reference/publication for age information |
| sample_age_notes | Optional: any potentially useful notes on the age of the samples |
| nuclear_sequencing_platform | What sequencing technology was used to generate nuclear data |
| nuclear_library_strategy | What library strategy was used to generate nuclear data, e.g. WGS or Targeted-Capture? Use "RNA-Seq" for ancient RNA data |
| nuclear_depth_of_coverage | Depth of sequencing coverage of the nuclear genome, if shotgun sequencing |
| nuclear_damage_treatment | Indication of whether characteristic ancient DNA damage has been enzymatically or chemically removed in a laboratory |
| nuclear_lib_strandedness | The strandedness of the original template DNA molecules used for constructing the sequencing library |
| nuclear_reference | Reference/publication for nuclear genomic data |
| mt_sequencing_platform | What sequencing technology was used to generate mitochondrial data |
| mt_library_strategy | What library strategy was used to generate mitochondrial data, e.g. Targeted-Capture or AMPLICON (for PCR-based experiments). If there is a mitochondrial sequence obtained from WGS data, and that sequence is deposited with an accession number recorded in the field "mt_accession", then use "WGS" here in the "mt_library_strategy" field |
| mt_targeted_region | What region of the mitochondrial genome was targeted? |
| mt_depth_of_coverage | Depth of sequencing coverage of the mitochondrial genome |
| mt_damage_treatment | Indication of whether characteristic ancient DNA damage has been enzymatically or chemically removed in a laboratory |
| mt_lib_strandedness | The strandedness of the original template DNA molecules used for constructing the sequencing library |
| mt_accession | Accession number for assembled mitochondrial data (not raw reads) |
| mt_reference | Reference for mitochondrial data |
| curator_comments | Optional: Any general comments from the curator  |
| curated_by | Listing of the people that curated this record, can be multiple. |
| curation_complete | Is this curation of this record complete? |

## **Contributors**

Anders Bergström, Katia Bougiouri, Emily M. Breslin, Molly Cassatt-Johnstone, Kevin G. Daly, Deon de Jager, Marco De Martino, Marianne Dehasque, Jolijn Erven, Róisín Ferguson, Paula Gardner, Lohit Garikipati, Owen Goodchild, Germán Hernández-Alonso, Alicja Anna Kaźmierkiewicz, Dani Kitaygorodskiy, Gisela Kopp, Juliana Larsdotter, William Marsh, Hannah M. Moots, Jonas Oppenheimer, George Popovici, Nikolaos Psonis, Lachie Scarsbrook, Mattias Sherman, Stuart F. Thompson, Laura C. Viñas-Caron, He Yu, Zhihan Zhao

