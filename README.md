# ParcelFlow

ParcelFlow combines order, payment and delivery records so repeated events don’t inflate sales figures.
Its [dashboard](report.html) shows revenue and delivery rates by city, helping teams spot where paid orders are still awaiting delivery.
In a [local test with 10,000 synthetic orders](SETUP.md#measured-run), calculating daily totals in advance cut the median city revenue query time from 15 ms to 0.412 ms (97%).
