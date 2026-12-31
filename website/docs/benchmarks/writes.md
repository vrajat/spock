# Writes

All from one W1M run on S3, from one m6gd.xlarge box in the bucket's region.

## Load and batch times against targets

Each bar is the measured wall time divided by the goal's limit (G7, G8, G9): 95.2 / 300 = 31.7%, 2.1 / 120 = 1.8%, 19.0 / 300 = 6.3%. The dashed line is the limit.

<figure>
  <img src="../assets/diagrams/write-targets.png" width="720" height="286" alt="Bar chart of wall time on S3 as a share of each goal's limit. Loading 1M documents took 31.7%, the 1% batch 1.8%, and the 10% batch 6.3%. A dashed line marks the limit at 100%.">
</figure>
