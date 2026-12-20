package com.voltpay.util;

import com.voltpay.model.Models.AccountView;
import com.voltpay.model.Models.CategoryView;
import com.voltpay.model.Models.FraudRuleView;

import java.util.List;

public final class SeedData {

    private SeedData() {}

    public static List<CategoryView> categories() {
        return List.of(
                new CategoryView("GROCERY",     "Groceries & Supermarkets", false, 5),
                new CategoryView("RETAIL",      "Retail & Apparel",         false, 10),
                new CategoryView("SAAS",        "Cloud & Software",         false, 8),
                new CategoryView("DINING",      "Dining & Cafes",           false, 6),
                new CategoryView("TRAVEL",      "Airlines & Hotels",        false, 18),
                new CategoryView("ELECTRONICS", "Consumer Electronics",     true,  25),
                new CategoryView("CRYPTO",      "Crypto Exchange",          true,  45),
                new CategoryView("GAMBLING",    "Online Gaming & Betting",  true,  50)
        );
    }

    public static List<FraudRuleView> rules() {
        return List.of(
                new FraudRuleView("HIGH_AMOUNT",    "High-Value Payment",      "Flags payments exceeding the configured single-transaction threshold (cents).", 250000, "FLAG",  true),
                new FraudRuleView("VELOCITY_COUNT", "Rapid Burst Velocity",    "Blocks when an account exceeds N transactions within the 60s TTL window.",        5,      "BLOCK", true),
                new FraudRuleView("VELOCITY_SUM",   "Sliding Window Spend",    "Flags when 60s cumulative spend exceeds threshold (cents).",                      400000, "FLAG",  true),
                new FraudRuleView("HIGH_RISK_MCC",  "High-Risk Merchant MCC",  "Flags transactions in CRYPTO, GAMBLING, or ELECTRONICS categories.",              1,      "FLAG",  true),
                new FraudRuleView("GEO_MISMATCH",   "Cross-Border Anomaly",    "Flags payments originating outside the account home country.",                    1,      "FLAG",  true),
                new FraudRuleView("CRITICAL_SCORE", "Auto-Block Risk Ceiling", "Blocks payment automatically if combined risk score reaches threshold.",          85,     "BLOCK", true)
        );
    }

    public static List<AccountView> accounts(int partitionCount) {
        return List.of(
                acct(1001, "Aarav Mehta",   "aarav.mehta@voltpay.io",   "ENTERPRISE", "US", 5000000, 1500000, partitionCount),
                acct(1002, "Maya Lin",      "maya.lin@voltpay.io",      "GOLD",       "US", 1850000, 600000,  partitionCount),
                acct(1003, "Liam OConnor",  "liam.oconnor@voltpay.io",  "STANDARD",   "GB", 750000,  300000,  partitionCount),
                acct(1004, "Sofia Alvarez", "sofia.alvarez@voltpay.io", "GOLD",       "ES", 1420000, 500000,  partitionCount),
                acct(1005, "Kenji Sato",    "kenji.sato@voltpay.io",    "ENTERPRISE", "JP", 4200000, 1200000, partitionCount),
                acct(1006, "Nadia Patel",   "nadia.patel@voltpay.io",   "STANDARD",   "IN", 640000,  250000,  partitionCount),
                acct(1007, "Lucas Meyer",   "lucas.meyer@voltpay.io",   "GOLD",       "DE", 1980000, 750000,  partitionCount),
                acct(1008, "Chloe Brooks",  "chloe.brooks@voltpay.io",  "STANDARD",   "US", 520000,  250000,  partitionCount)
        );
    }

    private static AccountView acct(long id, String name, String email, String tier,
                                    String country, long balance, long limit, int partitionCount) {
        return new AccountView(id, name, email, tier, country, balance, limit, "ACTIVE",
                partitionFor(id, partitionCount));
    }

    public static int partitionFor(long accountId, int partitionCount) {
        int count = Math.max(1, partitionCount);
        return Math.floorMod(Long.hashCode(accountId), count);
    }

    public static String[] SAMPLE_MERCHANTS = {
            "FreshMart Grocery", "CloudScale SaaS", "Orbit Airlines", "Bean & Brew Cafe",
            "TechHub Electronics", "CoinSwift Exchange", "Apex Retail", "LuckySpin Gaming",
            "Nordic Apparel", "Metro Diner", "VoltHost Cloud", "Global Hotels"
    };

    public static String[] SAMPLE_CATEGORIES = {
            "GROCERY", "SAAS", "TRAVEL", "DINING",
            "ELECTRONICS", "CRYPTO", "RETAIL", "GAMBLING",
            "RETAIL", "DINING", "SAAS", "TRAVEL"
    };

    public static String[] SAMPLE_COUNTRIES = {
            "US", "GB", "ES", "JP", "IN", "DE", "SG", "BR", "NG"
    };
}
