# Slope Walk

Single-page web app for walking, driving and flying over LiDAR DEM slopes (geohazard inspection practice).

**Open it:** https://chromamaps.github.io/slope-walk/

- **Laptop (Chrome / Edge):** open a LiDAR GeoTIFF folder, load a KMZ of sites, click a site.
- **Phone:** tap **Open area file…** and pick a `.swarea` exported from a laptop (side panel → Area package → Export area).
- `?mobile=1` forces the phone layout; `?area=<url>` opens a hosted area file.

No LiDAR, KMZ or area files are stored in this repository — terrain only travels from the user's own machine at runtime.

Imagery © Esri, Maxar, Earthstar Geographics. Libraries: three.js, Leaflet, geotiff.js, proj4js, JSZip (loaded from jsDelivr).
