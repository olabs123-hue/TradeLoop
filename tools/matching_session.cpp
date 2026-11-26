#include "tradeloop/matching_engine.hpp"
#include <iostream>
#include <string>
using namespace tradeloop;
int main(){
    MatchingEngine engine;
    std::string op;
    while(std::cin >> op){
        if(op=="N"){
            OrderId id; char side; Price price; Quantity qty;
            if(!(std::cin >> id >> side >> price >> qty)) return 2;
            auto r=engine.submit({id,side=='B'?Side::Buy:Side::Sell,OrderType::Limit,price,qty});
            std::cout << "{\"accepted\":" << (r.status==OrderStatus::Accepted?"true":"false") << ",\"trades\":[";
            for(size_t i=0;i<r.trades.size();++i){
                const auto &t=r.trades[i];
                if(i) std::cout << ',';
                std::cout << "{\"id\":" << t.trade_id << ",\"maker\":" << t.maker_id << ",\"taker\":" << t.taker_id << ",\"price\":" << t.price << ",\"quantity\":" << t.quantity << "}";
            }
            std::cout << "],\"resting\":" << r.resting << ",\"filled\":" << r.filled << "}" << std::endl;
        }else if(op=="C"){
            OrderId id;
            if(!(std::cin >> id)) return 2;
            std::cout << "{\"canceled\":" << (engine.cancel(id)?"true":"false") << "}" << std::endl;
        }else return 2;
    }
}
