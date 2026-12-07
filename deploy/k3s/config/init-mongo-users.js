// Runs once, on an empty data directory, as the admin user.
const databases = ["urban_air_quality", "urban_air_quality_collector", "urban_air_quality_quality"];
const roles = (names) => databases.flatMap((db) => names.map((role) => ({ role, db })));
const admin = db.getSiblingDB("admin");
// dbAdmin is needed for collMod, which schema initialization uses for validators.
admin.createUser({ user: "urban_air_app", pwd: process.env.APP_PASSWORD, roles: roles(["readWrite", "dbAdmin"]) });
admin.createUser({ user: "urban_air_reader", pwd: process.env.READER_PASSWORD, roles: roles(["read"]) });
