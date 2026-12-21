# Writes

All from one W1M run on S3, from one m6gd.xlarge box in the bucket's region.

## Load and batch times against targets

Each bar is the measured wall time divided by the goal's limit (G7, G8, G9): 95.2 / 300 = 31.7%, 2.1 / 120 = 1.8%, 19.0 / 300 = 6.3%. The line is the limit.

```mermaid
%%{init: {"themeVariables": {"xyChart": {"titleColor": "#808080", "xAxisLabelColor": "#808080", "xAxisTitleColor": "#808080", "xAxisTickColor": "#808080", "xAxisLineColor": "#808080", "yAxisLabelColor": "#808080", "yAxisTitleColor": "#808080", "yAxisTickColor": "#808080", "yAxisLineColor": "#808080", "backgroundColor": "transparent", "plotColorPalette": "#257de0, #f47230"}}}}%%
xychart-beta
    title "Wall time on S3 as % of the goal's limit (line = limit, 100%)"
    x-axis ["Load 1M docs", "1% batch", "10% batch"]
    y-axis "% of limit" 0 --> 110
    bar [31.7, 1.8, 6.3]
    line [100, 100, 100]
```
