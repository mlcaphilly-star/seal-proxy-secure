require('dotenv').config();
const { spawnSync } = require('child_process');
const result = spawnSync('shopify.cmd', ['theme','push','--path','.shopify-theme-deploy','--store',process.env.SHOP,'--password',process.env.SHOPIFY_CLI_THEME_TOKEN,'--live','--allow-live','--only','sections/admin-revenue-reports.liquid','--only','templates/page.admin-revenue-reports.liquid','--only','sections/admin-subscription-management.liquid','--only','templates/page.admin-subscription-management.liquid','--only','sections/admin-vacation-credits.liquid','--only','templates/page.vacation-credits-admin.liquid','--only','snippets/site-nav.liquid','--nodelete','--json'], {stdio:'inherit',env:process.env,shell:true});
process.exit(result.status === null ? 1 : result.status);
