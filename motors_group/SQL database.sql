
create table source_cars_data
(
   Branch_ID varchar(200),
   Dealer_ID varchar(200),
   Model_ID varchar(200),
   Revenue BIGINT,
   Units_Sold BIGINT,
   Date_ID varchar(200),
   Day int,
   Month int,
   Year int,
   BranchName varchar(2000),
   DealerName varchar(2000),
)




create table water_table(
  last_load varchar(2000)
);



create procedure updateWatermarkTable
   @lastload Varchar(200)
as
Begin
  begin transaction;
  update water_table
  set last_load =@lastload
  commit transaction;
  end;